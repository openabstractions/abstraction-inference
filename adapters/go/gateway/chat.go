package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"log"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/client"
	router "github.com/openabstractions/abstraction-router/go"
	digestfmt "github.com/openabstractions/abstraction-storage/go/digest"
)

// Chat is the chat@3 provider the window starts, observes and cancels
// requests on. *inference.Provider satisfies it.
type Chat interface {
	GetChatHistoryWindow(subject inference.Subject) wire.ChatHistoryRead
	StartV4(ctx context.Context, subject inference.Subject, request wire.RequestV4) wire.ChatAdmission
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
func sampling(content *wire.ChatContentV4, field string, raw json.RawMessage, integer bool) error {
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
func options(content *wire.ChatContentV4) *wire.ChatOptionsV4 {
	if content.Options == nil {
		content.Options = &wire.ChatOptionsV4{}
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
	// read names the pictures staged as the body arrived.
	read *chatRead
}

// dataURL is the picture of a data URL, or of the staged picture it names.
func (s *inlineImages) dataURL(field, url string) (wire.ChatInputPart, error) {
	if staged, ok := s.read.stagedPicture(url); ok {
		return staged.part, pictureError(field, staged.err)
	}
	data, err := dataURL(field, url)
	if err != nil {
		return wire.ChatInputPart{}, err
	}
	return s.part(field, data)
}

// base64 is the picture of base64 text, or of the staged picture it names.
func (s *inlineImages) base64(field, text string) (wire.ChatInputPart, error) {
	if staged, ok := s.read.stagedPicture(text); ok {
		return staged.part, pictureError(field, staged.err)
	}
	data, err := decodeBase64(field, text)
	if err != nil {
		return wire.ChatInputPart{}, err
	}
	return s.part(field, data)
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
// chatSeals is a request's part in the seal echo, on the routes that echo
// seals: its walk, and whether its messages were walked as they were cut.
type chatSeals struct {
	sealing
	walked bool
}

// startChat admits req. seals is its part in the seal echo, nil on a route
// that echoes none.
func (w *Window) startChat(r *http.Request, b Bound, grant Grant, req wire.RequestV4, images []inlineImage, seals *chatSeals) (admission wire.ChatAdmission, stored inference.ContentOutcome) {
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
	if seals != nil {
		// A staged body's messages got their seals as they were cut.
		if !seals.walked {
			w.echo.attach(subject, &seals.sealing, &req)
		}
		w.echo.settle(subject, &seals.sealing, &req)
		defer func() {
			if admission.Outcome == wire.ChatStartOutcomeAccepted {
				w.echo.expect(subject, admission.Request, &seals.sealing)
			}
		}()
	}
	req.Identity = client.RequestIdentity{Key: newRequestKey(), HistoryEpoch: history.Window.HistoryEpoch}
	reason, bound := w.holdForQuestions(r, ctx, b, req.Target.Model, "", func(ctx context.Context) (bool, string) {
		if stored = w.storeImages(ctx, b, images); stored != inference.ContentResolved {
			return stored == inference.ContentForbidden, storeRefusedReason
		}
		admission = w.cfg.Chat.StartV4(chatAdmissionCaller{ctx, b}, subject, req)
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
	// A reply that ends any other way leaves no chain behind.
	defer w.echo.asking(subject, id)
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
				if asked, ok := w.echo.asking(subject, id); ok && e.End.Outcome == wire.ChatResultOutcomeCompleted {
					var caller listen.RequestCaller
					if peer := b.Peer(); peer != nil {
						caller = listen.CallerOf(peer)
					}
					turn, calls := echo.turn()
					if !calls {
						// A text answer finishes the tool loop whose seals
						// the request carried; its own thought is kept as
						// a finished loop's.
						w.echo.finish(asked.used)
					}
					w.echo.remember(subject, caller, model, asked.chain, turn, echo.seals, !calls)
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

// sealEcho keeps the reasoning seals of replies that called tools, for the
// gateway's clients, which cannot carry them: an OpenAI-compatible client
// returns a tool-call turn without its reasoning, and a reasoner such as
// deepseek-reasoner refuses that turn without it (INF-Q9). When the same
// caller returns the turn, the window sends the seals as that assistant
// message's chat@3 replay. They are kept by caller and the digests of the
// chat before the turn and of the turn's calls. A
// turn whose digest finds nothing travels without seals, with one log line.
// The provider sends seals only to a server of the seal's own wire.
// Another program presenting the same turn receives nothing.
//
// Kept seals count in the request table to the byte, under their caller as
// its requests do, and never hold a request up. A
// seal's loop is finished once a reply answers a request that carried it
// with text. Every push-out takes finished loops' seals before running
// ones', the longest unused first. A request that does not fit takes room
// from its own program's seals when its own share is short, else from the
// program holding the most seal bytes. A new seal pushes out its own
// program's when its own share is short; when the total is, other programs'
// finished ones, largest holder first, then its own. A finished loop's new
// seal, a text answer's, pushes out finished loops' seals only. Other
// programs' running loops keep their seals. Finished loops keep theirs
// while there is room: a host may still read them from its prompt cache.
type sealEcho struct {
	mu sync.Mutex
	// table is the request table seals count in; nil counts nothing.
	table *listen.RequestTable
	seals map[string]*keptSeal
	// holders holds each caller's seals.
	holders map[listen.RequestCaller]*callerSeals
	// subjects counts the kept seals of each subject.
	subjects map[string]int
	// clock stamps each use of a seal.
	clock uint64
	// asked holds each admitted request on an echoing route, by caller
	// and request id, until its reply ends, however it ends: its size is
	// the running requests, which each caller's budget bounds.
	asked map[string]askedRequest
	// sealed names the models that gave seals to any caller, with the
	// wires of the routes that served them, the seals' origins: giving
	// seals is a fact about the model. A model
	// may be served on more than one wire, as DeepSeek's is.
	sealed map[string]map[string]bool
	// finishing counts the finished-loop seals finding room, by caller and
	// size, the keep request the table's reclaim names: those push out
	// finished loops' seals only, never a running loop's.
	finishing map[finishingKeep]int
	// closed is set when the window closes: no seal is kept after it.
	closed bool
}

// finishingKeep is one keep request of a finished loop's seal: its caller
// and size. A running loop's seal of the same caller and size at the same
// moment is taken for one.
type finishingKeep struct {
	caller listen.RequestCaller
	size   int64
}

// keptSeal is one reply's seals and the room they hold.
type keptSeal struct {
	key      string
	subject  string
	holder   listen.RequestCaller
	seals    []wire.ReasoningSeal
	size     int64
	finished bool
	// used is the clock when a request last carried the seals, or when
	// they came.
	used    uint64
	release func()
}

// callerSeals is the seals one caller keeps.
type callerSeals struct {
	kept  []*keptSeal
	bytes int64
}

// askedRequest is what the window keeps of a running request: the chain
// over it and the seals it carried.
type askedRequest struct {
	chain sealChain
	used  []string
}

// expect keeps the chain over request id of subject, and the seals it
// carried, until its reply ends.
func (e *sealEcho) expect(subject inference.Subject, id string, s *sealing) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.asked == nil {
		e.asked = map[string]askedRequest{}
	}
	e.asked[callerKey(subject)+id] = askedRequest{chain: s.chain, used: s.used}
}

// callerKey names subject in the echo's maps.
func callerKey(subject inference.Subject) string {
	return subject.Account + "\x00" + subject.Program + "\x00"
}

// asking returns what the window kept of request id of subject and
// forgets it; false when the request was not admitted on an echoing route.
func (e *sealEcho) asking(subject inference.Subject, id string) (askedRequest, bool) {
	key := callerKey(subject) + id
	e.mu.Lock()
	defer e.mu.Unlock()
	asked, ok := e.asked[key]
	delete(e.asked, key)
	return asked, ok
}

// finish marks the seals a request carried as of a finished loop: its
// reply answered with text.
func (e *sealEcho) finish(used []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, key := range used {
		if k := e.seals[key]; k != nil {
			k.finished = true
		}
	}
}

// sealsFrom reports whether replies of model gave any caller seals on a
// route on the wire named on.
func (e *sealEcho) sealsFrom(model, on string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sealed[model][on]
}

// toolCall is one tool call of a turn, as the seal key reads it.
type toolCall struct{ id, name, arguments string }

// sealKey is the key of a turn's seals: the caller, then SHA-256 over the
// prefix digest of what was said before the turn and the turn digest.
func sealKey(subject inference.Subject, prefix sealChain, turn string) string {
	h := sha256.New()
	h.Write(prefix.sum[:])
	h.Write([]byte(turn))
	return subject.Account + "\x00" + subject.Program + "\x00" + hex.EncodeToString(h.Sum(nil))
}

// turnDigest is the turn digest of an assistant turn, whether it answers in
// text, calls tools or both: a tag, then its parts as sealChain.add writes
// them. Its texts count as one, joined in order ahead of its calls, so a reply
// the writer sends back as one string and a client's array of text parts give
// one turn; an empty text adds nothing, so content "", null and no content give
// one turn too.
func turnDigest(parts []wire.ChatInputPart) string {
	return turnOf(joinedText(parts), parts)
}

// turnOf is the turn digest of a turn whose joined texts have digest text
// (empty for none) and whose other parts are parts' calls.
func turnOf(text string, parts []wire.ChatInputPart) string {
	h := sha256.New()
	writeField(h, "assistant-turn/2")
	writeParts(h, text, parts)
	return string(h.Sum(nil))
}

// callsTurn is the turn digest of a turn that only calls tools.
func callsTurn(calls []toolCall) string {
	parts := make([]wire.ChatInputPart, 0, len(calls))
	for _, c := range calls {
		parts = append(parts, wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: c.id, Name: c.name, Arguments: c.arguments})
	}
	return turnDigest(parts)
}

// emptyText reports a text part without text, which no digest counts.
func emptyText(part wire.ChatInputPart) bool {
	return part.Kind == wire.PartKindText && part.Text == "" && part.Digest == ""
}

// joinedText is the content digest of a message's texts joined in order,
// empty when it has none: the SHA-256 of their bytes, a single text's
// content digest. Several texts of which one is staged by digest cannot
// be joined without its bytes; the digests of the texts in order stand in
// for them, under a mark no content digest has.
func joinedText(parts []wire.ChatInputPart) string {
	var texts []wire.ChatInputPart
	for _, part := range parts {
		if part.Kind == wire.PartKindText && !emptyText(part) {
			texts = append(texts, part)
		}
	}
	switch len(texts) {
	case 0:
		return ""
	case 1:
		return contentDigest(texts[0])
	}
	joined := sha256.New()
	for _, part := range texts {
		if part.Text == "" {
			h := sha256.New()
			for _, part := range texts {
				writeField(h, contentDigest(part))
			}
			return "texts:" + hex.EncodeToString(h.Sum(nil))
		}
		joined.Write([]byte(part.Text))
	}
	return digestfmt.Hex(joined.Sum(nil))
}

// writeParts writes a message's parts to a digest: its texts as one text
// part of digest text, when it has any, then each other part in order, its
// kind and its content digest, or a call's id, name and arguments (the
// form, "staged" or "jcs", then the digest or the JCS text), or a result's
// call id and content digest.
func writeParts(h hash.Hash, text string, parts []wire.ChatInputPart) {
	if text != "" {
		writeField(h, wire.PartKindText.String())
		writeField(h, text)
	}
	for _, part := range parts {
		switch part.Kind {
		case wire.PartKindImage:
			writeField(h, part.Kind.String())
			writeField(h, contentDigest(part))
		case wire.PartKindToolCall:
			writeField(h, part.Kind.String())
			writeField(h, part.CallID)
			writeField(h, part.Name)
			// Each call names the form of its arguments ahead of them:
			// staged by digest, or in JCS form.
			if part.Arguments == "" && part.Digest != "" {
				writeField(h, "staged")
				writeField(h, part.Digest)
			} else {
				writeField(h, "jcs")
				writeField(h, canonicalArguments(part.Arguments))
			}
		case wire.PartKindToolResult:
			writeField(h, part.Kind.String())
			writeField(h, part.CallID)
			writeField(h, contentDigest(part))
		}
	}
}

// writeField writes one length-prefixed field of a digest.
func writeField(h hash.Hash, field string) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(field)))
	h.Write(n[:])
	h.Write([]byte(field))
}

// sealChain is the prefix digest: a SHA-256 chain over the chat before a
// turn, message by message. A message adds its
// role and each of its parts: system and user text, user pictures, the
// assistant's text and tool calls (in the turn digest's form) and tool
// results. A text or picture counts by the SHA-256 of its bytes, so a part
// sent inline and one the gateway staged by digest add the same. No
// reasoning enters it: neither the gateway's seals nor thinking a client
// sends back.
type sealChain struct{ sum [sha256.Size]byte }

// add moves the chain past m.
func (c *sealChain) add(m *wire.ChatMessage) {
	h := sha256.New()
	h.Write(c.sum[:])
	writeField(h, m.Role.String())
	writeParts(h, joinedText(m.Parts), m.Parts)
	copy(c.sum[:], h.Sum(nil))
}

// contentDigest is the SHA-256 of a part's bytes in the store's digest
// form: the digest of a staged or stored part as it is, else of
// its inline text.
func contentDigest(part wire.ChatInputPart) string {
	if part.Digest != "" && part.Text == "" {
		return part.Digest
	}
	sum := sha256.Sum256([]byte(part.Text))
	return digestfmt.Hex(sum[:])
}

// canonicalArguments is a tool call's arguments in RFC 8785 (JCS) form,
// as any client that parses them and writes them
// again still spells them: keys sorted by UTF-16 code units, no spaces, the
// shortest string escapes, and every number read as an IEEE double and
// written as JSON.stringify writes it. Text that is no JSON stays as it is.
func canonicalArguments(arguments string) string {
	decoder := json.NewDecoder(strings.NewReader(arguments))
	decoder.UseNumber()
	var v any
	if err := decoder.Decode(&v); err != nil || decoder.More() {
		return arguments
	}
	var b bytes.Buffer
	if !writeCanonical(&b, v) {
		return arguments
	}
	return b.String()
}

func writeCanonical(b *bytes.Buffer, v any) bool {
	switch t := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return lessUTF16(keys[i], keys[j]) })
		b.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			writeCanonicalString(b, k)
			b.WriteByte(':')
			if !writeCanonical(b, t[k]) {
				return false
			}
		}
		b.WriteByte('}')
	case []any:
		b.WriteByte('[')
		for i, item := range t {
			if i > 0 {
				b.WriteByte(',')
			}
			if !writeCanonical(b, item) {
				return false
			}
		}
		b.WriteByte(']')
	case json.Number:
		f, err := strconv.ParseFloat(t.String(), 64)
		if err != nil {
			// Past the largest double: no client writes it again either.
			return false
		}
		b.WriteString(ecmaNumber(f))
	case string:
		writeCanonicalString(b, t)
	case bool:
		b.WriteString(strconv.FormatBool(t))
	case nil:
		b.WriteString("null")
	default:
		return false
	}
	return true
}

// lessUTF16 orders two keys by their UTF-16 code units.
func lessUTF16(a, b string) bool {
	x, y := utf16.Encode([]rune(a)), utf16.Encode([]rune(b))
	for i := 0; i < len(x) && i < len(y); i++ {
		if x[i] != y[i] {
			return x[i] < y[i]
		}
	}
	return len(x) < len(y)
}

// ecmaNumber is f as ECMAScript's Number::toString writes it, the form
// RFC 8785 section 3.2.2.3 names.
func ecmaNumber(f float64) string {
	if f == 0 {
		return "0"
	}
	sign := ""
	if f < 0 {
		sign, f = "-", -f
	}
	// d.ddde±x: the shortest digits that read back as f.
	e := strconv.FormatFloat(f, 'e', -1, 64)
	mark := strings.IndexByte(e, 'e')
	digits := strings.Replace(e[:mark], ".", "", 1)
	exponent, _ := strconv.Atoi(e[mark+1:])
	k, n := len(digits), exponent+1
	switch {
	case k <= n && n <= 21:
		return sign + digits + strings.Repeat("0", n-k)
	case 0 < n && n <= 21:
		return sign + digits[:n] + "." + digits[n:]
	case -6 < n && n <= 0:
		return sign + "0." + strings.Repeat("0", -n) + digits
	}
	mantissa := digits[:1]
	if k > 1 {
		mantissa += "." + digits[1:]
	}
	if n-1 >= 0 {
		return sign + mantissa + "e+" + strconv.Itoa(n-1)
	}
	return sign + mantissa + "e" + strconv.Itoa(n-1)
}

// writeCanonicalString writes s with the escapes RFC 8785 section 3.2.2.2 keeps:
// quote, backslash and the control characters, \b \t \n \f \r by name and
// the rest as \u00xx; every other character as itself.
func writeCanonicalString(b *bytes.Buffer, s string) {
	const hexDigits = "0123456789abcdef"
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"':
			b.WriteString(`\"`)
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\b':
			b.WriteString(`\b`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\f':
			b.WriteString(`\f`)
		case r == '\r':
			b.WriteString(`\r`)
		case r < 0x20:
			b.WriteString(`\u00`)
			b.WriteByte(hexDigits[r>>4])
			b.WriteByte(hexDigits[r&0xf])
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
}

// toolCallsOf is m's tool calls in order.
func toolCallsOf(m *wire.ChatMessage) []toolCall {
	var calls []toolCall
	for _, part := range m.Parts {
		if part.Kind == wire.PartKindToolCall {
			calls = append(calls, toolCall{part.CallID, part.Name, part.Arguments})
		}
	}
	return calls
}

func sealSize(seals []wire.ReasoningSeal) int {
	n := 0
	for _, s := range seals {
		n += len(s.Bytes) + len(s.Origin)
	}
	return n
}

// remember keeps one reply of model's seals under its turn digest, its tool
// calls' or its text's, after prefix, the chain over the request that asked
// for the reply, for caller. A text answer's seal is kept as a finished
// loop's, the first to go when room is short. A reply whose seals find no
// room is not kept: a tool turn later goes with reasoning off on
// Anthropic's wire, and elsewhere the chat sends no earlier thought.
func (e *sealEcho) remember(subject inference.Subject, caller listen.RequestCaller, model string, prefix sealChain, turn string, seals []wire.ReasoningSeal, finished bool) {
	if len(seals) == 0 {
		return
	}
	k := &keptSeal{key: sealKey(subject, prefix, turn), subject: callerKey(subject), holder: caller, seals: seals, size: int64(sealSize(seals)), finished: finished}
	e.mu.Lock()
	if e.sealed == nil {
		e.sealed = map[string]map[string]bool{}
	}
	if e.sealed[model] == nil {
		e.sealed[model] = map[string]bool{}
	}
	for _, seal := range seals {
		e.sealed[model][seal.Origin] = true
	}
	if e.closed {
		e.mu.Unlock()
		return
	}
	if e.seals == nil {
		e.seals, e.holders, e.subjects = map[string]*keptSeal{}, map[listen.RequestCaller]*callerSeals{}, map[string]int{}
	}
	if old := e.seals[k.key]; old != nil {
		e.forget(old)
	}
	// The table runs the reclaimers, this window's among them, while the
	// seal does not fit.
	keeping := finishingKeep{caller, k.size}
	if finished {
		if e.finishing == nil {
			e.finishing = map[finishingKeep]int{}
		}
		e.finishing[keeping]++
	}
	e.mu.Unlock()
	release, err := e.keep(caller, k.size)
	e.mu.Lock()
	defer e.mu.Unlock()
	if finished {
		if e.finishing[keeping]--; e.finishing[keeping] == 0 {
			delete(e.finishing, keeping)
		}
	}
	if err != nil {
		log.Printf("gateway: the reasoning seals of a reply to %s find no room in the request table; they are not kept", subject.Program)
		return
	}
	if e.closed {
		release()
		return
	}
	k.release = release
	if old := e.seals[k.key]; old != nil {
		e.forget(old)
	}
	c := e.holders[k.holder]
	if c == nil {
		c = &callerSeals{}
		e.holders[k.holder] = c
	}
	e.clock++
	k.used = e.clock
	c.kept = append(c.kept, k)
	c.bytes += k.size
	e.seals[k.key] = k
	e.subjects[k.subject]++
}

// keep counts n bytes of caller's seals in the table.
func (e *sealEcho) keep(caller listen.RequestCaller, n int64) (func(), error) {
	if e.table == nil {
		return func() {}, nil
	}
	return e.table.Keep(caller, n)
}

// reclaim is the window's reclaimer: it frees seals for a request or a new
// seal of caller that is short, until short reports nothing short or no
// seal is left whose freeing would make room.
func (e *sealEcho) reclaim(need listen.Need, short func() listen.Shortage) {
	caller := need.Caller
	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		s := short()
		var gone *keptSeal
		// A finished loop's new seal never pushes out a running loop's.
		running := need.Keep == 0 || e.finishing[finishingKeep{caller, need.Keep}] == 0
		switch {
		case s.Own:
			gone = e.holders[caller].leastUsed(true)
			if gone == nil && running {
				gone = e.holders[caller].leastUsed(false)
			}
		case s.Account || s.Total:
			among := e.among(caller, s)
			if need.Keep > 0 {
				gone = e.roomForASeal(caller, among, running)
			} else if gone = e.largest(true, among); gone == nil {
				gone = e.largest(false, among)
			}
		}
		if gone == nil {
			return
		}
		e.forget(gone)
	}
}

// among admits the holders whose seals free room for caller under s: those
// of caller's unproven account when only that is short, else all.
func (e *sealEcho) among(caller listen.RequestCaller, s listen.Shortage) func(listen.RequestCaller) bool {
	account, unproven := caller.UnprovenAccount()
	if !s.Account || s.Total || !unproven {
		return func(listen.RequestCaller) bool { return true }
	}
	return func(holder listen.RequestCaller) bool {
		other, ok := holder.UnprovenAccount()
		return ok && other == account
	}
}

// roomForASeal picks the seal a new seal from caller pushes out when the
// total or caller's account is short: other programs' seals of finished
// loops, largest holder first, then caller's own, finished first; caller's
// running loops' only when running, as a running loop's new seal may. Other
// programs' running loops keep theirs. nil when none is left.
func (e *sealEcho) roomForASeal(caller listen.RequestCaller, among func(listen.RequestCaller) bool, running bool) *keptSeal {
	if gone := e.largest(true, func(holder listen.RequestCaller) bool { return holder != caller && among(holder) }); gone != nil {
		return gone
	}
	if gone := e.holders[caller].leastUsed(true); gone != nil || !running {
		return gone
	}
	return e.holders[caller].leastUsed(false)
}

// largestHolder is the holder among those among admits that holds the most
// seal bytes; when finished, among those that keep any finished loop's seal.
func (e *sealEcho) largestHolder(finished bool, among func(listen.RequestCaller) bool) *callerSeals {
	var most *callerSeals
	for holder, c := range e.holders {
		if !among(holder) || finished && c.leastUsed(true) == nil {
			continue
		}
		if most == nil || c.bytes > most.bytes {
			most = c
		}
	}
	return most
}

// largest is the longest unused seal of the largest holder among those
// among admits; when finished, its longest unused finished loop's seal.
func (e *sealEcho) largest(finished bool, among func(listen.RequestCaller) bool) *keptSeal {
	return e.largestHolder(finished, among).leastUsed(finished)
}

// forget drops k and gives its room back.
func (e *sealEcho) forget(k *keptSeal) {
	if k.release != nil {
		k.release()
	}
	if c := e.holders[k.holder]; c != nil {
		c.drop(k)
		if len(c.kept) == 0 {
			delete(e.holders, k.holder)
		}
	}
	delete(e.seals, k.key)
	if e.subjects[k.subject]--; e.subjects[k.subject] <= 0 {
		delete(e.subjects, k.subject)
	}
}

// forgetAll drops every kept seal and gives its room back.
func (e *sealEcho) forgetAll() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	for _, k := range e.seals {
		e.forget(k)
	}
}

// leastUsed is c's longest unused seal, a finished loop's when finished;
// nil when it has none or c is nil.
func (c *callerSeals) leastUsed(finished bool) *keptSeal {
	if c == nil {
		return nil
	}
	var least *keptSeal
	for _, k := range c.kept {
		if finished && !k.finished {
			continue
		}
		if least == nil || k.used < least.used {
			least = k
		}
	}
	return least
}

// drop takes k out of c.
func (c *callerSeals) drop(k *keptSeal) {
	for i, kept := range c.kept {
		if kept == k {
			c.kept = append(c.kept[:i], c.kept[i+1:]...)
			c.bytes -= k.size
			return
		}
	}
}

// attach gives each assistant message of req that carries no replay of its
// own the seals kept for its tool calls, in s.
func (e *sealEcho) attach(subject inference.Subject, s *sealing, req *wire.RequestV4) {
	for i := range req.Content.Messages {
		e.attachMessage(subject, s, &req.Content.Messages[i])
	}
}

// sealing is one request's walk through its messages for seals: the chain
// so far, and the tool turns that found none.
type sealing struct {
	chain  sealChain
	missed int
	first  string
	// newestMissed is true when the request's newest assistant message is
	// a tool turn that found no seal: reasoning stays off for the rest of
	// that tool loop and comes back with the next question's answer.
	newestMissed bool
	// used names the kept seals the request carries.
	used []string
}

// attachMessage gives m, an assistant message that carries no replay of its
// own, the seals kept for its tool calls, or for its answer, after s's
// chain, and moves the chain past m.
func (e *sealEcho) attachMessage(subject inference.Subject, s *sealing, m *wire.ChatMessage) {
	prefix := s.chain
	s.chain.add(m)
	if m.Role != wire.RoleAssistant {
		return
	}
	s.newestMissed = false
	if len(m.Reasoning) > 0 {
		return
	}
	calls := toolCallsOf(m)
	text := joinedText(m.Parts)
	if len(calls) == 0 && text == "" {
		return
	}
	key := sealKey(subject, prefix, turnOf(text, m.Parts))
	e.mu.Lock()
	var seals []wire.ReasoningSeal
	k, ok := e.seals[key]
	if ok {
		seals = k.seals
		e.clock++
		k.used = e.clock
	}
	e.mu.Unlock()
	if !ok {
		// A text answer without its thought is the provider's to weigh
		// (all or none); the counts and the fallback are the tool turns'.
		if len(calls) == 0 {
			return
		}
		if s.missed == 0 {
			s.first = calls[0].id
		}
		s.missed++
		s.newestMissed = true
		return
	}
	if len(m.Parts)+len(seals) > inference.MaxMessageParts {
		return
	}
	s.used = append(s.used, key)
	for block, seal := range seals {
		m.Reasoning = append(m.Reasoning, wire.ChatReplay{Block: int64(block), Seal: seal})
	}
}

// settle ends s for req, now that its model is named. When the newest tool
// turn found no seal and any of that model's seals came from a route on
// Anthropic's wire, the request travels with reasoning off: Anthropic
// refuses a tool turn without its thinking, and the provider then sends no
// seal at all. Every other wire keeps the
// reasoning asked for, and the provider sends it a chat's earlier thoughts
// all or none. A model that never gave seals, such as a local engine's,
// keeps its reasoning. One log line names the turns that missed.
func (e *sealEcho) settle(subject inference.Subject, s *sealing, req *wire.RequestV4) {
	if s.missed == 0 {
		return
	}
	off := s.newestMissed && e.sealsFrom(req.Target.Model, router.WireAnthropicMessages)
	if off {
		if req.Content.Options == nil {
			req.Content.Options = &wire.ChatOptionsV4{}
		}
		req.Content.Options.Reasoning = &wire.ChatReasoningV4{Level: wire.ChatReasoningLevelNone}
	}
	if off || e.kept(subject) {
		log.Printf("gateway: %d tool turns from %s found no reasoning seal, the first with call %q; they travel without one (reasoning off for this request: %t)", s.missed, subject.Program, s.first, off)
	}
}

// kept reports whether the window keeps any seal for subject, so turns
// that find none are worth a log line.
func (e *sealEcho) kept(subject inference.Subject) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.subjects[callerKey(subject)] > 0
}

// replyEcho collects one reply's seals and its answer as its parts
// arrive: a running SHA-256 over its texts joined in order, as the writer
// joins them, and its tool calls in block order. A call's first part names
// it; later parts of its block carry more of its arguments.
type replyEcho struct {
	seals []wire.ReasoningSeal
	text  hash.Hash
	calls []wire.ChatInputPart
	args  []*strings.Builder
	block map[int64]int
}

// turn is the reply's turn digest, as the turn a client sends back gives
// it, and whether the reply calls a tool.
func (r *replyEcho) turn() (string, bool) {
	text := ""
	if r.text != nil {
		text = digestfmt.Hex(r.text.Sum(nil))
	}
	for i, b := range r.args {
		r.calls[i].Arguments = b.String()
	}
	return turnOf(text, r.calls), len(r.calls) > 0
}

func (r *replyEcho) add(p *wire.ChatPart) {
	if p.Seal != nil {
		r.seals = append(r.seals, *p.Seal)
	}
	switch p.Kind {
	case wire.ChatPartKindText:
		if p.Text != "" {
			if r.text == nil {
				r.text = sha256.New()
			}
			r.text.Write([]byte(p.Text))
		}
		return
	case wire.ChatPartKindToolCall:
	default:
		return
	}
	at, seen := r.block[p.Block]
	if !seen {
		if r.block == nil {
			r.block = map[int64]int{}
		}
		at = len(r.calls)
		r.block[p.Block] = at
		r.calls = append(r.calls, wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: p.CallID, Name: p.Name})
		r.args = append(r.args, &strings.Builder{})
	}
	r.args[at].WriteString(p.Arguments)
}

// usageCount is a reported count, 0 when unreported.
func usageCount(n *int64) int64 {
	if n == nil {
		return 0
	}
	return *n
}
