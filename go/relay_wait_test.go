package inference

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	router "github.com/openabstractions/abstraction-router/go"
)

// observeCall is one relayed Observe as the leaf received it.
type observeCall struct{ cursor, waitMS int64 }

// waitedChat is a native leaf's chat@1 whose first Observe is a wait that
// ended with nothing new; its second carries the reply.
type waitedChat struct {
	mu       sync.Mutex
	observes []observeCall
}

func (*waitedChat) Start(wire.Request) (wire.Admission, error) {
	return wire.Admission{Outcome: wire.StartOutcomeAccepted, Operation: "leaf-op", Host: "leaf", Model: "fixture-chat"}, nil
}

func (c *waitedChat) Observe(_ string, cursor, _, _, waitMS int64) (wire.DeltaPage, error) {
	c.mu.Lock()
	c.observes = append(c.observes, observeCall{cursor, waitMS})
	first := len(c.observes) == 1
	c.mu.Unlock()
	if first || cursor != 0 {
		return wire.DeltaPage{Outcome: wire.PageOutcomePage, Deltas: []wire.Delta{}, Next: cursor}, nil
	}
	text := "hello"
	end := wire.Reply{Outcome: wire.ReplyOutcomeCompleted, Message: wire.Message{Role: wire.RoleAssistant, Parts: []wire.Part{}}, StopReason: wire.StopReasonEnd}
	return wire.DeltaPage{Outcome: wire.PageOutcomePage, Deltas: []wire.Delta{
		{Sequence: 0, Kind: wire.DeltaKindPart, Part: &wire.Part{Kind: wire.PartKindText, Text: text}},
		{Sequence: 1, Kind: wire.DeltaKindEnd, End: &end},
	}, Next: 2, AtEnd: true}, nil
}

func (*waitedChat) Cancel(string) (wire.Cancellation, error) {
	return wire.Cancellation{Outcome: wire.CancelOutcomeEnded}, nil
}

// nativeChatFixture serves chat@1 from handler on the identity-bound native
// transport, one ReceiveFramed and one Reply per connection, as
// service/host.go serves it.
func nativeChatFixture(t *testing.T, handler wire.Chat) *router.Host {
	t.Helper()
	dispatcher := &wire.ChatDispatcher{Handler: handler}
	return nativeChatDispatcherFixture(t, dispatcher.ExchangeFrame)
}

func nativeChatDispatcherFixture(t *testing.T, exchange func([]byte) ([]byte, error)) *router.Host {
	t.Helper()
	if programProofUnavailable() {
		t.Skip("Program proof unavailable")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	endpoint := nativeFixtureEndpoint(t, "inf-chat-"+fixtureSuffix())
	l, err := listen.ListenFramed(endpoint, listen.Program)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				call, err := listen.ReceiveFramed(ctx, conn, listen.Program, 1<<20)
				if err != nil {
					return
				}
				defer call.Close()
				if reply, err := exchange(call.Frame); err == nil {
					call.Reply(reply)
				}
			}()
		}
	}()
	host, err := router.NewNative("leaf", endpoint, listen.ServerExpectation{Principal: principalOfThisProcess(t), Program: exe}, []string{"fixture-chat"}, []string{router.ProfileChat})
	if err != nil {
		t.Fatal(err)
	}
	return host
}

type nativeStartFailure struct {
	wire.ChatV3
	ctx     context.Context
	entered chan struct{}
	release chan struct{}
}

func (*nativeStartFailure) GetHistoryWindow() (wire.ChatHistoryRead, error) {
	window := &acceptance.HistoryWindow{LogicalOwner: "fixture-leaf", HistoryEpoch: "native-fixture-epoch"}
	return wire.ChatHistoryRead{Outcome: wire.ChatHistoryOutcomeAvailable, Window: window}, nil
}

func (f *nativeStartFailure) Start(wire.RequestV3) (wire.ChatAdmission, error) {
	close(f.entered)
	select {
	case <-f.release:
		return wire.ChatAdmission{}, &wire.ServiceError{Code: "fixture_new_service_error", Message: "private leaf detail"}
	case <-f.ctx.Done():
		return wire.ChatAdmission{}, f.ctx.Err()
	}
}

func TestNativeChatStartErrorRequiresCallerAndTerminalPage(t *testing.T) {
	// Bound the admitted fixture call while the test observes it in progress.
	const fixtureBudget = 5 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
	defer cancel()
	leaf := &nativeStartFailure{ctx: ctx, entered: make(chan struct{}), release: make(chan struct{})}
	dispatch := &wire.ChatV3Dispatcher{Handler: leaf}
	p, err := New(Config{Router: router.New(nativeChatDispatcherFixture(t, dispatch.ExchangeFrame)),
		ChatLogicalOwner: "fixture-runtime",
		Decide:           func(context.Context, Subject, string, string) (string, error) { return "permitted", nil },
		Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
			return nil, "not_permitted"
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); p.Close() }()

	request := chat3RequestFixture()
	request.Target.Model = "fixture-chat"
	history := p.GetChatHistoryWindow(caller)
	if history.Outcome != wire.ChatHistoryOutcomeAvailable || history.Window == nil {
		t.Fatal(history)
	}
	request.Identity.HistoryEpoch = history.Window.HistoryEpoch
	admission := p.StartV3(ctx, caller, request)
	if admission.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatal(admission)
	}
	select {
	case <-leaf.entered:
	case <-ctx.Done():
		t.Fatal("authorized native Start was not reached")
	}
	page, code := p.ObserveV3WithServiceError(ctx, caller, admission.Request, 0, 256, 65536, 0)
	if page.Outcome != wire.PageOutcomePage || page.AtEnd || code != "" {
		t.Fatalf("premature native error %q, page %+v", code, page)
	}
	close(leaf.release)
	for !page.AtEnd && ctx.Err() == nil {
		page, code = p.ObserveV3WithServiceError(ctx, caller, admission.Request, page.Next, 256, 65536, 250)
		if page.Outcome != wire.PageOutcomePage {
			t.Fatal(page)
		}
	}
	if !page.AtEnd || code != "fixture_new_service_error" || len(page.Events) == 0 {
		t.Fatalf("terminal page %+v, native error %q", page, code)
	}
	end := page.Events[len(page.Events)-1].End
	if end == nil || end.Outcome != wire.ChatResultOutcomeFailed || end.Cause != "remote:uncertain" {
		t.Fatalf("native code or detail changed wire terminal: %+v", end)
	}
	for _, control := range []struct {
		subject Subject
		id      string
	}{
		{Subject{Account: "other", Program: caller.Program}, admission.Request},
		{Subject{Account: caller.Account, Program: "/apps/other"}, admission.Request},
		{caller, "other-request"},
	} {
		if got, code := p.ObserveV3WithServiceError(ctx, control.subject, control.id, 0, 1, 65536, 0); code != "" || got.Outcome != wire.PageOutcomeUnknown {
			t.Fatalf("other caller or operation read an error: %+v %q", got, code)
		}
	}
	if _, code := p.ObserveV3WithServiceError(ctx, caller, admission.Request, page.Next, 1, 65536, 0); code != "" {
		t.Fatalf("post-terminal cursor read an error: %q", code)
	}
}

// TestNativeRelayObservesAgainAfterAnEmptyWait: an empty page is a leaf's
// wait that ended with nothing new. The relay asks again at once from the
// same cursor with the same wait, and makes one Observe per page the leaf
// answers.
func TestNativeRelayObservesAgainAfterAnEmptyWait(t *testing.T) {
	leaf := &waitedChat{}
	p, err := New(Config{Router: router.New(nativeChatFixture(t, leaf)),
		Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil },
		Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
			return nil, "not_permitted"
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	a := p.Start(t.Context(), caller, wire.Request{Model: "fixture-chat",
		Messages:   []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{{Kind: wire.PartKindText, Text: "Say hello"}}}},
		Guarantees: []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}})
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	text, end, _ := drain(t, p, caller, a.Operation)
	if end.Outcome != wire.ReplyOutcomeCompleted || text != "hello" {
		t.Fatalf("end %+v text %q", end, text)
	}
	leaf.mu.Lock()
	defer leaf.mu.Unlock()
	want := []observeCall{{0, remoteObserveWaitMS}, {0, remoteObserveWaitMS}}
	if len(leaf.observes) != len(want) || leaf.observes[0] != want[0] || leaf.observes[1] != want[1] {
		t.Fatalf("observes %+v, want %+v", leaf.observes, want)
	}
}
