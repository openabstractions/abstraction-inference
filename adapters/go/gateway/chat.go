package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/client"
)

// Chat is the chat@3 provider the window starts, observes and cancels
// requests on. *inference.Provider satisfies it.
type Chat interface {
	GetChatHistoryWindow(subject inference.Subject) wire.ChatHistoryRead
	StartV3(ctx context.Context, subject inference.Subject, request wire.RequestV3) wire.ChatAdmission
	ObserveV3(ctx context.Context, subject inference.Subject, id string, cursor, maxEvents, maxBytes, waitMS int64) wire.ChatPage
	CancelV3(ctx context.Context, subject inference.Subject, id string) wire.ChatCancellation
}

// answerWaitMS is one Observe wait of a plain answer.
const answerWaitMS = 25000

// streamWaitMS is one Observe wait of a stream: a client that times out on a
// silent read hears the load's progress again at least this often. Tests
// shorten it.
var streamWaitMS int64 = 10000

// errUnsupported names request fields the window cannot honour (rulings
// 2026-11-22, 0.9.0 polish tickets, GATEWAY-PASS-THROUGH): the request is
// refused 400 before admission. fields are spelled as the client sends them.
type errUnsupported struct{ fields []string }

func (e errUnsupported) Error() string { return "field:" + strings.Join(e.fields, ",") }

func unsupported(fields ...string) errUnsupported { return errUnsupported{fields: fields} }

// message is the plain sentence the client reads.
func (e errUnsupported) message() string {
	verb := "is"
	if len(e.fields) > 1 {
		verb = "are"
	}
	return fmt.Sprintf("%s %s not supported by the OpenAbstractions gateway; remove it from the request", strings.Join(e.fields, ", "), verb)
}

// present reports whether a raw JSON value is set: absent and null are not.
func present(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && string(raw) != "null"
}

// topFields sorts body's set top-level fields into those the wire models,
// bookkeeping fields the window accepts and ignores, and the rest, which it
// cannot honour.
func topFields(body map[string]json.RawMessage, modeled, bookkeeping map[string]bool) (kept, unknown []string) {
	for name, raw := range body {
		switch {
		case !present(raw) || modeled[name]:
		case bookkeeping[name]:
			kept = append(kept, name)
		default:
			unknown = append(unknown, name)
		}
	}
	sort.Strings(kept)
	sort.Strings(unknown)
	return kept, unknown
}

// logBookkeeping names the bookkeeping fields a request carried, without
// their values: a field's value can carry the caller's data.
func logBookkeeping(wireName string, b Bound, model string, kept []string) {
	if len(kept) > 0 {
		log.Printf("inference gateway: %s request from %s for model %q ignored bookkeeping fields: %s",
			wireName, b.Subject().Program, model, strings.Join(kept, ", "))
	}
}

// sampling is one sampling field's chat@3 extension (ruling 4 of the
// 2026-11-22 review): its value is the field's JSON number, and the request
// requires it, so a model that does not take it refuses the request.
func sampling(content *wire.ChatContent, field string, raw json.RawMessage, integer bool) error {
	if !present(raw) {
		return nil
	}
	var n json.Number
	if json.Unmarshal(raw, &n) != nil {
		return fmt.Errorf("%s is not a number", field)
	}
	if _, err := n.Int64(); integer && err != nil {
		return fmt.Errorf("%s is not an integer", field)
	}
	key := "sampling/" + field
	if content.Extensions == nil {
		content.Extensions = map[string]string{}
	}
	content.Extensions[key] = n.String()
	content.RequiredExtensions = append(content.RequiredExtensions, key)
	return nil
}

// options returns content's options, creating them.
func options(content *wire.ChatContent) *wire.ChatOptions {
	if content.Options == nil {
		content.Options = &wire.ChatOptions{}
	}
	return content.Options
}

func milli(t float64) *wire.Temperature {
	return &wire.Temperature{Milli: int64(math.Round(t * 1000))}
}

// textParts is texts as input parts; an empty message keeps one empty text
// part, as chat@3 requires one part.
func textParts(texts []string) []wire.ChatInputPart {
	parts := make([]wire.ChatInputPart, 0, len(texts))
	for _, t := range texts {
		parts = append(parts, wire.ChatInputPart{Kind: wire.PartKindText, Text: t})
	}
	if len(parts) == 0 {
		parts = append(parts, wire.ChatInputPart{Kind: wire.PartKindText})
	}
	return parts
}

// maxChatBodyBytes bounds one chat or messages request body. A body carries
// its images inline, base64 encoded; the window stores them and sends chat@3
// their digests (GATEWAY-VISION-INPUT).
const maxChatBodyBytes = 32 << 20

// inlineImage is one image a chat request carries in its body: the bytes the
// window stores for the caller, and the digest and media type of the chat@3
// image part that names them.
type inlineImage struct {
	digest, mediaType string
	data              []byte
}

// inlineImages collects a request's images, each digest once.
type inlineImages struct {
	list []inlineImage
	seen map[string]bool
}

// part is data as a chat@3 image part. field names the client's field in a
// refusal. The media type is the one the bytes show, which the provider
// checks again against the stored content.
func (s *inlineImages) part(field string, data []byte) (wire.ChatInputPart, error) {
	if len(data) == 0 {
		return wire.ChatInputPart{}, fmt.Errorf("%s holds no image", field)
	}
	media := http.DetectContentType(data)
	switch media {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
	default:
		return wire.ChatInputPart{}, fmt.Errorf("%s is not a PNG, JPEG, GIF or WebP image", field)
	}
	digest := gatewayDigest(data)
	if !s.seen[digest] {
		if s.seen == nil {
			s.seen = map[string]bool{}
		}
		s.seen[digest] = true
		s.list = append(s.list, inlineImage{digest: digest, mediaType: media, data: data})
	}
	return wire.ChatInputPart{Kind: wire.PartKindImage, Digest: digest, MediaType: media}, nil
}

// decodeBase64 reads an image's base64 text, padded or not.
func decodeBase64(field, text string) ([]byte, error) {
	text = strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' {
			return -1
		}
		return r
	}, text)
	data, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		if data, err = base64.RawStdEncoding.DecodeString(strings.TrimRight(text, "=")); err != nil {
			return nil, fmt.Errorf("%s is not base64", field)
		}
	}
	return data, nil
}

// dataURL reads the image of a base64 data URL. A remote URL is refused: the
// window fetches nothing for its caller.
func dataURL(field, url string) ([]byte, error) {
	lower := strings.ToLower(url)
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		return nil, unsupported(field + " with a remote URL")
	}
	meta, payload, ok := strings.Cut(url, ",")
	if !ok || !strings.HasPrefix(lower, "data:") || !strings.HasSuffix(strings.ToLower(meta), ";base64") {
		return nil, fmt.Errorf("%s is not a base64 data URL", field)
	}
	return decodeBase64(field, payload)
}

// storeImages stores each of a request's images for the bound subject on ctx,
// which carries the hold's first-use collector. It stops at the first image
// the store does not take.
func (w *Window) storeImages(ctx context.Context, b Bound, images []inlineImage) inference.ContentOutcome {
	if len(images) > 0 && w.cfg.StoreContent == nil {
		return inference.ContentUnavailable
	}
	for _, image := range images {
		if outcome := w.cfg.StoreContent(ctx, b.Subject(), image.digest, image.data); outcome != inference.ContentResolved {
			return outcome
		}
	}
	return inference.ContentResolved
}

// newRequestKey is a fresh chat@3 idempotency key: a gateway client sends
// each request once and names none of its own.
func newRequestKey() string {
	var b [16]byte
	//unchecked: crypto/rand.Read never returns an error (Go 1.24+)
	rand.Read(b[:])
	return "gateway-" + hex.EncodeToString(b[:])
}

// startChat admits a chat@3 request for the bound subject under the key's
// grant, held for its first-use questions (holdForQuestions). The request's
// images are stored first within the same hold, as startStored stores an
// upload. The request's identity is a fresh key in the provider's current
// history epoch. When the last attempt stopped at the store, stored is the
// store's outcome and the admission is forbidden with storeRefusedReason and
// the questions still pending; otherwise stored is ContentResolved.
func (w *Window) startChat(r *http.Request, b Bound, grant Grant, req wire.RequestV3, images []inlineImage) (admission wire.ChatAdmission, stored inference.ContentOutcome) {
	ctx := routed(r.Context(), b)
	if held := requestHoldOf(r); held != nil {
		ctx = inference.WithRequestHold(ctx, held.keep)
	}
	switch {
	case grant.Credential != "":
		req.Content.Guarantees, req.Content.Credential = []wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}, grant.Credential
	case grant.Declared:
		req.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}
		ctx = inference.WithDeclaredCredential(ctx)
	default:
		// No guarantee: this machine first, then the person's paired
		// runtimes.
		req.Content.Guarantees = []wire.ChatGuarantee{}
	}
	subject := b.Subject()
	history := w.cfg.Chat.GetChatHistoryWindow(subject)
	if history.Outcome != wire.ChatHistoryOutcomeAvailable || history.Window == nil {
		reason := "history:" + history.Outcome.String()
		w.report(fmt.Errorf("gateway: chat@3 history window: %s", history.Outcome))
		w.record(inference.Record{Rung: b.Rung(), Account: subject.Account, Program: subject.Program, Model: req.Target.Model, Outcome: wire.ChatStartOutcomeUnavailable.String(), Reason: reason})
		return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeUnavailable, Reason: reason}, inference.ContentResolved
	}
	w.echo.attach(subject, &req)
	req.Identity = client.RequestIdentity{Key: newRequestKey(), HistoryEpoch: history.Window.HistoryEpoch}
	reason, bound := w.holdForQuestions(r, ctx, b, req.Target.Model, "", func(ctx context.Context) (bool, string) {
		if stored = w.storeImages(ctx, b, images); stored != inference.ContentResolved {
			return stored == inference.ContentForbidden, storeRefusedReason
		}
		admission = w.cfg.Chat.StartV3(chatAdmissionCaller{ctx, b}, subject, req)
		return admission.Outcome == wire.ChatStartOutcomeNotPermitted || admission.Outcome == wire.ChatStartOutcomeForbidden, admission.Reason
	})
	if !bound {
		return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeForbidden, Reason: reason}, inference.ContentResolved
	}
	if stored != inference.ContentResolved {
		return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeForbidden, Reason: reason}, stored
	}
	admission.Reason = reason
	return admission, stored
}

type chatAdmissionCaller struct {
	context.Context
	bound Bound
}

type chatObservationCaller struct {
	context.Context
	bound Bound
}

func (c chatAdmissionCaller) ChatPermissionProofOwner() (func(*identity.Peer) bool, func(*identity.Peer) (*identity.Binding, error), func(context.Context) bool, <-chan struct{}) {
	owner, verified := c.bound.(*loopbackBound)
	if !verified {
		return nil, nil, nil, nil
	}
	done := c.Done()
	current := func(peer *identity.Peer) bool {
		select {
		case <-done:
			return false
		default:
		}
		now := time.Now()
		newest := owner.newest.Load()
		return peer != nil && newest != nil && newest.peer == peer && (newest.expires.IsZero() || now.Before(newest.expires))
	}
	matches := func(ctx context.Context) bool {
		observed, ok := ctx.(chatObservationCaller)
		return ok && observed.bound == owner && observed.Done() == done && observed.Err() == nil
	}
	retain := func(peer *identity.Peer) (*identity.Binding, error) {
		owner.mu.Lock()
		defer owner.mu.Unlock()
		if owner.closed || !current(peer) {
			return nil, identity.ErrNoBinding
		}
		return owner.binding.RetainProcess()
	}
	return current, retain, matches, done
}

// ChatOperationCaller transfers the bound caller check and the pending
// standing fence. The operation retains only the request's Done channel.
func (c chatAdmissionCaller) ChatOperationCaller() (func() *identity.Peer, func(*identity.Peer, func()) bool) {
	bound, subject, done := c.bound, c.bound.Subject(), c.Done()
	read := func() *identity.Peer {
		select {
		case <-done:
			return nil
		default:
		}
		if bound.Recheck() != nil || bound.Subject() != subject {
			return nil
		}
		peer := bound.Peer()
		if peer == nil {
			return nil
		}
		current, err := LoopbackSubject(peer)
		if err != nil || current != subject {
			return nil
		}
		select {
		case <-done:
			return nil
		default:
			return peer
		}
	}
	owner, ok := bound.(*loopbackBound)
	if !ok {
		return read, nil
	}
	return read, func(peer *identity.Peer, record func()) bool {
		owner.mu.Lock()
		defer owner.mu.Unlock()
		if owner.closed || owner.peer != peer || owner.subject != subject {
			return false
		}
		if until := owner.binding.EvidenceValidUntil(); !until.IsZero() && !clock().Before(until) {
			return false
		}
		select {
		case <-done:
			return false
		default:
		}
		record()
		return true
	}
}

// answerAdmission writes the answer to a chat admission that is not accepted
// (chatRefusal). It reports whether the request was accepted.
func (w *Window) answerAdmission(rw http.ResponseWriter, b Bound, model string, admission wire.ChatAdmission, stored inference.ContentOutcome, fields map[string]string) bool {
	answer, accepted := w.chatRefusal(b, model, admission, stored, fields)
	if !accepted {
		answer.write(rw)
	}
	return accepted
}

// chatRefusal is the answer to a chat admission that is not accepted: the
// store's failure when the request's images were not stored, or else the
// provider's refusal. accepted is true when there is none.
func (w *Window) chatRefusal(b Bound, model string, admission wire.ChatAdmission, stored inference.ContentOutcome, fields map[string]string) (answer refusal, accepted bool) {
	if stored == inference.ContentTooLarge {
		s := b.Subject()
		w.record(inference.Record{Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "invalid", Reason: "content:too-large"})
		return pictureTooLarge, false
	}
	if stored != inference.ContentResolved {
		return w.uploadRefusal(b, "", model, stored, admission.Reason), false
	}
	if admission.Outcome != wire.ChatStartOutcomeAccepted {
		return admissionRefusal(admission, model, fields), false
	}
	return refusal{}, true
}

// observeChat yields each event of an admitted chat@3 request until its end,
// waiting waitMS per page. idle runs after a page that brought no event. It
// cancels the request when the client leaves or emit or idle fails, and
// returns the terminal result. A completed reply that called tools leaves its
// reasoning seals with the window for the caller and model (sealEcho).
func (w *Window) observeChat(r *http.Request, b Bound, model, id string, waitMS int64, stall time.Duration, emit func(wire.ChatEvent) bool, idle func() bool) (*wire.ChatResult, bool) {
	return w.observeChatWith(r, b, model, id, waitMS, stall, emit, idle, w.cfg.Chat.ObserveV3)
}

type chatPageReader func(context.Context, inference.Subject, string, int64, int64, int64, int64) wire.ChatPage

// Once the engine has sent output, a gap longer than stall with no further
// output ends the request as failed with cause stalled and cancels it at the
// engine. A zero stall leaves gaps to the caller's context.
func (w *Window) observeChatWith(r *http.Request, b Bound, model, id string, waitMS int64, stall time.Duration, emit func(wire.ChatEvent) bool, idle func() bool, observe chatPageReader) (*wire.ChatResult, bool) {
	subject := b.Subject()
	cursor := int64(0)
	var echo replyEcho
	var output time.Time
	observeContext := chatObservationCaller{r.Context(), b}
	for {
		wait := waitMS
		if stall > 0 && !output.IsZero() {
			left := stall - time.Since(output)
			if left <= 0 {
				w.report(fmt.Errorf("gateway: stream %s: the engine sent nothing for %v; ending the stream", id, stall))
				w.cfg.Chat.CancelV3(r.Context(), subject, id)
				return &wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: "stalled"}, true
			}
			wait = min(wait, max(left.Milliseconds(), 1))
		}
		page := observe(observeContext, subject, id, cursor, 256, 65536, wait)
		if r.Context().Err() != nil {
			w.cfg.Chat.CancelV3(r.Context(), subject, id)
			return nil, false
		}
		if page.Outcome != wire.PageOutcomePage {
			w.report(fmt.Errorf("gateway: observe %s: %s", id, page.Outcome))
			w.cfg.Chat.CancelV3(r.Context(), subject, id)
			return &wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: "observe:" + page.Outcome.String()}, true
		}
		if len(page.Events) == 0 && idle != nil && !idle() {
			w.cfg.Chat.CancelV3(r.Context(), subject, id)
			return nil, false
		}
		for _, e := range page.Events {
			if e.Kind == wire.ChatEventKindPart && e.Part != nil {
				echo.add(e.Part)
			}
			if e.Kind != wire.ChatEventKindProgress {
				output = time.Now()
			}
			if e.Kind == wire.ChatEventKindEnd && e.End != nil {
				if e.End.Outcome == wire.ChatResultOutcomeCompleted {
					w.echo.remember(subject, model, echo.callIDs, echo.seals)
				}
				if !emit(e) {
					return nil, false
				}
				return e.End, true
			}
			if !emit(e) {
				w.cfg.Chat.CancelV3(r.Context(), subject, id)
				return nil, false
			}
		}
		cursor = page.Next
	}
}

// foldChat observes an admitted request to its end and folds its events,
// public reasoning kept.
func (w *Window) foldChat(r *http.Request, b Bound, model, id string) (client.ChatV3Reply, bool) {
	return w.foldChatWith(r, b, model, id, w.cfg.Chat.ObserveV3)
}

func (w *Window) foldChatWith(r *http.Request, b Bound, model, id string, observe chatPageReader) (client.ChatV3Reply, bool) {
	fold := client.NewFoldV3(true, 0)
	end, ok := w.observeChatWith(r, b, model, id, answerWaitMS, 0, func(e wire.ChatEvent) bool {
		if err := fold.Add(e); err != nil {
			w.report(fmt.Errorf("gateway: fold %s: %w", id, err))
		}
		return true
	}, nil, observe)
	if !ok {
		return client.ChatV3Reply{}, false
	}
	reply, folded := fold.Reply()
	if !folded {
		reply.Result = *end
	}
	return reply, true
}

// foldOpenAIChat also reads the local native Start error on the terminal page.
func (w *Window) foldOpenAIChat(r *http.Request, b Bound, model, id string) (client.ChatV3Reply, wire.ServiceErrorCode, bool) {
	observe := w.cfg.Chat.ObserveV3
	var code wire.ServiceErrorCode
	if source, ok := w.cfg.Chat.(interface {
		ObserveV3WithServiceError(context.Context, inference.Subject, string, int64, int64, int64, int64) (wire.ChatPage, wire.ServiceErrorCode)
	}); ok {
		observe = func(ctx context.Context, subject inference.Subject, id string, cursor, maxEvents, maxBytes, waitMS int64) wire.ChatPage {
			page, observed := source.ObserveV3WithServiceError(ctx, subject, id, cursor, maxEvents, maxBytes, waitMS)
			code = ""
			if page.Outcome == wire.PageOutcomePage && page.AtEnd && len(page.Events) != 0 {
				last := page.Events[len(page.Events)-1]
				if last.Kind == wire.ChatEventKindEnd && last.End != nil && last.End.Outcome == wire.ChatResultOutcomeFailed {
					code = observed
				}
			}
			return page
		}
	}
	reply, ok := w.foldChatWith(r, b, model, id, observe)
	return reply, code, ok
}

// progressLine is a load progress event as display words: the phase, and the
// provider's numbers when it reported them.
func progressLine(p *wire.ChatProgress) string {
	line := string(p.Phase)
	if p.Done != nil && p.Total != nil {
		line += fmt.Sprintf(" %d/%d", *p.Done, *p.Total)
		if p.Unit != "" {
			line += " " + p.Unit
		}
	}
	return strings.Map(func(r rune) rune {
		if r < ' ' {
			return ' '
		}
		return r
	}, line)
}

// admissionRefusal answers a refused admission. An unsupported refusal names
// the client's field when fields knows the provider's reason word.
func admissionRefusal(a wire.ChatAdmission, model string, fields map[string]string) refusal {
	if answer, ok := partTooLarge(a.Reason); ok {
		return answer
	}
	answer := refusalOf(a.Outcome.String(), a.Reason)
	if status, ok := ipcE2HTTPStatus(answer.code); ok && status != answer.status {
		answer.bodyStatus, answer.status = answer.status, status
	}
	if a.Outcome == wire.ChatStartOutcomeUnsupported {
		word, _, _ := strings.Cut(a.Reason, " ")
		if field, ok := fields[word]; ok {
			answer.message = fmt.Sprintf("%s is not supported by the model %q (%s)", field, model, a.Reason)
		}
	}
	answer.retryAfter = retryAfter(a.RetryAfterMs)
	return answer
}

// resultRefusal answers a request that ended other than completed. Accepted
// work that failed is the model server's failure, 502, and 503 when the
// server named when to try again; a context overflow is the client's invalid
// request (INF-Q7).
func resultRefusal(end *wire.ChatResult) refusal {
	if end.Outcome == wire.ChatResultOutcomeCancelled {
		return refusalOf("cancelled", end.Cause)
	}
	if answer, ok := partTooLarge(end.Cause); ok {
		return answer
	}
	if _, _, overflow := contextOverflow(end.Cause); overflow {
		return refusalOf("refused", end.Cause)
	}
	answer := refusalOf(end.Outcome.String(), end.Cause)
	answer.status = http.StatusBadGateway
	if after := retryAfter(end.RetryAfterMs); after > 0 {
		answer.status, answer.retryAfter = http.StatusServiceUnavailable, after
	}
	return answer
}

func retryAfter(ms *int64) time.Duration {
	if ms == nil || *ms <= 0 {
		return 0
	}
	return time.Duration(*ms) * time.Millisecond
}

// retryAfterHeader is a delay as whole seconds, rounded up.
func retryAfterHeader(d time.Duration) string {
	return strconv.FormatInt(int64((d+time.Second-1)/time.Second), 10)
}

// sealEchoLimit and sealEchoBytes bound the kept seals by call and by total
// bytes, as INF-Q9 bounds the service's traces; the oldest go first.
const (
	sealEchoLimit = 1024
	sealEchoBytes = 32 << 20
)

// sealEcho keeps the reasoning seals of replies that called tools, for the
// gateway's clients, which cannot carry them: an OpenAI-compatible client
// returns a tool-call turn without its reasoning, and a reasoner such as
// deepseek-reasoner refuses that turn without it (INF-Q9). When the same
// caller returns the call for the same model, the window sends the seals as
// that assistant message's chat@3 replay; the provider sends them only to a
// server of the seal's own wire. Another program presenting the same call id
// receives nothing.
type sealEcho struct {
	mu    sync.Mutex
	seals map[string][]wire.ReasoningSeal
	order []string
	bytes int
}

func sealKey(subject inference.Subject, model, callID string) string {
	return subject.Account + "\x00" + subject.Program + "\x00" + model + "\x00" + callID
}

func sealSize(seals []wire.ReasoningSeal) int {
	n := 0
	for _, s := range seals {
		n += len(s.Bytes) + len(s.Origin)
	}
	return n
}

// remember keeps seals for each call id of one reply.
func (e *sealEcho) remember(subject inference.Subject, model string, callIDs []string, seals []wire.ReasoningSeal) {
	size := sealSize(seals)
	if len(seals) == 0 || size > sealEchoBytes {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.seals == nil {
		e.seals = map[string][]wire.ReasoningSeal{}
	}
	for _, id := range callIDs {
		if id == "" {
			continue
		}
		key := sealKey(subject, model, id)
		if old, seen := e.seals[key]; seen {
			e.bytes -= sealSize(old)
		} else {
			e.order = append(e.order, key)
		}
		e.seals[key] = seals
		e.bytes += size
	}
	for len(e.order) > sealEchoLimit || e.bytes > sealEchoBytes {
		e.bytes -= sealSize(e.seals[e.order[0]])
		delete(e.seals, e.order[0])
		e.order = e.order[1:]
	}
}

// attach gives each assistant message of req that carries no replay of its
// own the seals kept for one of its calls.
func (e *sealEcho) attach(subject inference.Subject, req *wire.RequestV3) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := range req.Content.Messages {
		m := &req.Content.Messages[i]
		if m.Role != wire.RoleAssistant || len(m.Reasoning) > 0 {
			continue
		}
		for _, part := range m.Parts {
			seals, ok := e.seals[sealKey(subject, req.Target.Model, part.CallID)]
			if part.Kind != wire.PartKindToolCall || !ok || len(m.Parts)+len(seals) > inference.MaxMessageParts {
				continue
			}
			for block, seal := range seals {
				m.Reasoning = append(m.Reasoning, wire.ChatReplay{Block: int64(block), Seal: seal})
			}
			break
		}
	}
}

// replyEcho collects one reply's seals and call ids as its parts arrive.
type replyEcho struct {
	seals   []wire.ReasoningSeal
	callIDs []string
}

func (r *replyEcho) add(p *wire.ChatPart) {
	if p.Seal != nil {
		r.seals = append(r.seals, *p.Seal)
	}
	if p.Kind == wire.ChatPartKindToolCall && p.CallID != "" {
		r.callIDs = append(r.callIDs, p.CallID)
	}
}

// usageCount is a reported count, 0 when unreported.
func usageCount(n *int64) int64 {
	if n == nil {
		return 0
	}
	return *n
}
