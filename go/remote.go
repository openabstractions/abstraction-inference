package inference

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// remoteChat delegates an operation to another runtime over the remote
// transport (CONTRACT "Remote runtimes"). The request travels unchanged except
// for the chosen model name and the claim of the program that asked; the
// remote binds this runtime's certificate, applies the named credential from
// its own holder, and its deltas are relayed. No header or key crosses.
type remoteChat struct{}

// remoteRequestReason never treats an unclassified error as proof that no
// request reached the remote. Decoding can fail after execution and a reply.
// Neither word authorizes a retry or fallback after dispatch.
func remoteRequestReason(err error) string {
	if errors.Is(err, listen.ErrCallerProofUnmet) ||
		(errors.Is(err, listen.ErrRequestNotSent) && !errors.Is(err, listen.ErrRequestUncertain)) {
		return "remote:unreachable"
	}
	return "remote:uncertain"
}

// requestBusyReason is a receiver that holds as many request bytes as it
// allows. Nothing was dispatched, so a later request may succeed.
const requestBusyReason = "busy:request_bytes"

// requestRefused is the reply to a Start refused for its size before it was
// dispatched: too large ends as a context overflow, and a full receiver as
// busy. A reply that was too large is no such refusal, since the Start ran.
func requestRefused(err error) (wire.Reply, bool) {
	var unencoded *wire.Refusal
	// An encoder refuses at offset zero. A later offset is a place in a reply.
	if errors.As(err, &unencoded) && unencoded.Word == "encoded_size" && unencoded.Offset == 0 {
		return overflowed(0, 0), true
	}
	if !errors.Is(err, listen.ErrRequestNotSent) || errors.Is(err, listen.ErrRequestUncertain) {
		return wire.Reply{}, false
	}
	switch {
	case errors.Is(err, listen.ErrFrameTooLarge):
		return overflowed(0, 0), true
	case errors.Is(err, listen.ErrRequestBusy):
		return failed(wire.ReplyOutcomeUnavailable, requestBusyReason), true
	}
	return wire.Reply{}, false
}

const engineStopUnconfirmed = "engine:stop_unconfirmed"

func imageStopUnconfirmed(outcome wire.ReplyOutcome, reason string) bool {
	return outcome == wire.ReplyOutcomeUnavailable && reason == engineStopUnconfirmed
}

// A cancellation request cannot establish that engine or remote work ended.
func executionUncertain(op *operation, outcome wire.ReplyOutcome, reason string) bool {
	if outcome != wire.ReplyOutcomeUnavailable {
		return false
	}
	return op.remote && reason == "remote:uncertain" ||
		op.profile == router.ProfileImage && (reason == engineStopUnconfirmed || op.hasUnconfirmedStop())
}

// forwardedRemoteExtensions carries a display claim for the bound local
// caller. Remote authority comes from the receiving runtime's pinned peer.
func forwardedRemoteExtensions(values map[string]string, required []string, program string) (map[string]string, []string) {
	out, needed := forwardedNativeExtensions(values, required, filepath.Base(program))
	delete(out, CacheScopeExtension)
	delete(out, CachePartitionExtension)
	return out, needed
}

// unsupported leaves non-extension feature checks to the remote. The selected
// registration's required extension inventory is checked before authority.
func (remoteChat) unsupported(wire.Request) string { return "" }

// remoteObserveWaitMS is how long one relayed Observe waits at the remote.
const remoteObserveWaitMS = 20000

func (remoteChat) run(ctx context.Context, _ *http.Client, host *router.Host, model string, req wire.Request, _ map[string][]byte, _ map[string]string, s *stream) wire.Reply {
	transport, ok := host.RemoteTransport()
	if !ok {
		return failed(wire.ReplyOutcomeUnavailable, "remote:transport")
	}
	forwarded := req
	forwarded.Model = model
	forwarded.Extensions, forwarded.RequiredExtensions = forwardedRemoteExtensions(req.Extensions, req.RequiredExtensions, s.op.subject.Program)
	admission, err := wire.NewChatClient(transport.WithContext(ctx)).Start(forwarded)
	if reply, refused := requestRefused(err); refused {
		return reply
	}
	if err != nil {
		return failed(wire.ReplyOutcomeUnavailable, remoteRequestReason(err))
	}
	if admission.Outcome != wire.StartOutcomeAccepted {
		outcome := replyFromStart(admission.Outcome)
		if !outcome.Known() {
			outcome = wire.ReplyOutcomeUnavailable
		}
		return failed(outcome, "remote:"+admission.Reason)
	}
	cancel := func() {
		stop, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		//unchecked: best-effort cancel in a cleanup closure; the caller already has its own error and nothing left to receive a second one
		wire.NewChatClient(transport.WithContext(stop)).Cancel(admission.Operation)
	}
	cursor := int64(0)
	for {
		page, err := wire.NewChatClient(transport.WithContext(ctx)).Observe(admission.Operation, cursor, 256, 65536, remoteObserveWaitMS)
		if ctx.Err() != nil {
			cancel()
			return failed(wire.ReplyOutcomeCancelled, "caller")
		}
		if err != nil {
			cancel()
			return failed(wire.ReplyOutcomeUnavailable, "remote:unreachable")
		}
		switch page.Outcome {
		case wire.PageOutcomePage:
		default:
			cancel()
			return failed(wire.ReplyOutcomeUnavailable, "remote:"+page.Outcome.String())
		}
		if !validateRelayChatPage(page, cursor) {
			cancel()
			return failed(wire.ReplyOutcomeUnavailable, "remote:invalid_page")
		}
		for _, d := range page.Deltas {
			switch d.Kind {
			case wire.DeltaKindPart:
				if d.Part != nil {
					s.part(d.Index, *d.Part)
				}
			case wire.DeltaKindUsage:
				if d.Usage != nil {
					s.usage(*d.Usage)
				}
			case wire.DeltaKindEnd:
				if d.End != nil {
					return *d.End
				}
			}
		}
		cursor = page.Next
	}
}
