package inference

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/openabstractions/abstraction-facade/go-core/redact"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// adapter speaks one upstream wire.
type adapter interface {
	// unsupported names the first request feature this wire cannot serve, as
	// feature:<name> or extension:<key>, or "".
	unsupported(req wire.Request) string
	// run sends the request with headers applied once, emits deltas through s,
	// and returns the reply's outcome, reason, stop reason, usage and cost.
	run(ctx context.Context, client *http.Client, host *router.Host, model string, req wire.Request, images map[string][]byte, headers map[string]string, s *stream) wire.Reply
}

type wireAdapterDeclaration struct {
	chat  adapter
	relay bool
}

// One declaration per router wire_kinds member, plus the native IPC binding.
var wireAdapters = map[string]wireAdapterDeclaration{
	router.WireOpenAICompatible:     {chat: openAI{}},
	router.WireAnthropicMessages:    {chat: anthropic{}},
	router.WireDeepgramPrerecorded:  {},
	router.WireElevenLabsStream:     {},
	router.WireStabilityV2Beta:      {},
	router.WireFalQueue:             {},
	router.WireReplicatePredictions: {},
	router.WireOpenAIRealtime:       {},
	router.WireRemote:               {chat: remoteChat{}, relay: true},
	router.WireNative:               {chat: nativeChat{}, relay: true},
}

func adapterFor(kind string) adapter {
	return wireAdapters[kind].chat
}

// usesFeatures returns the features a request uses, in catalogue order.
func usesFeatures(req wire.Request) []string {
	var out []string
	if len(req.Tools) > 0 {
		out = append(out, FeatureTools)
	}
	if req.Options != nil && req.Options.JSONSchema != "" {
		out = append(out, FeatureJSONSchema)
	}
	for _, m := range req.Messages {
		for _, part := range m.Parts {
			if part.Kind == wire.PartKindImage {
				return append(out, FeatureVision)
			}
		}
	}
	return out
}

// unsupportedBy checks features against a wire's set and required extensions
// against the keys it knows. A nil known set leaves extension checks to the
// selected native or remote host's registered profile inventory.
func unsupportedBy(req wire.Request, served map[string]bool, known map[string]bool) string {
	for _, f := range usesFeatures(req) {
		if !served[f] {
			return "feature:" + f
		}
	}
	for _, key := range req.RequiredExtensions {
		if known != nil && !known[key] {
			return "extension:" + key
		}
	}
	return ""
}

func failed(outcome wire.ReplyOutcome, reason string) wire.Reply {
	return wire.Reply{Outcome: outcome, Reason: reason, StopReason: wire.StopReasonNoStop}
}

// A credential is applied to the declared model server for one request.
// Refuse redirects before net/http copies a custom credential header to a
// target the credentials holder has not approved.
func credentialRequestClient(client *http.Client, headers map[string]string) *http.Client {
	if len(headers) == 0 {
		return client
	}
	copy := *client
	copy.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("upstream credential redirect refused")
	}
	return &copy
}

// post sends one chat request. The returned reply is set when no stream
// follows. history says the request carries messages its client can compact
// (chatHistory).
func post(ctx context.Context, client *http.Client, address string, body any, headers map[string]string, history bool) (*http.Response, *wire.Reply) {
	raw, err := json.Marshal(body)
	if err != nil {
		r := failed(wire.ReplyOutcomeInvalid, "upstream:encoding")
		return nil, &r
	}
	open := func() io.ReadCloser { return io.NopCloser(bytes.NewReader(raw)) }
	return postBody(ctx, client, address, int64(len(raw)), open, headers, nil, history)
}

// chatHistory reports whether req carries a message before its newest one
// that its client can compact: a message of a stored list, or an earlier
// inline message other than system text.
func chatHistory(ctx context.Context, req wire.Request) bool {
	if chat3Listed(ctx) > 0 {
		return true
	}
	n := 0
	for _, m := range req.Messages {
		if m.Role != wire.RoleSystem {
			n++
		}
	}
	return n > 1
}

// postBody sends one chat request whose body open writes afresh on each call:
// the first send and each one the transport repeats (GetBody).
func postBody(ctx context.Context, client *http.Client, address string, length int64, open func() io.ReadCloser, headers map[string]string, diagnostic *string, history bool) (*http.Response, *wire.Reply) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, http.NoBody)
	if err != nil {
		r := failed(wire.ReplyOutcomeUnavailable, "upstream:address")
		return nil, &r
	}
	req.ContentLength = length
	req.Body = open()
	req.GetBody = func() (io.ReadCloser, error) { return open(), nil }
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	generationSent(ctx)
	resp, err := credentialRequestClient(client, headers).Do(req)
	if err != nil {
		outcome, reason := wire.ReplyOutcomeUnavailable, "upstream:unreachable"
		switch {
		case errors.Is(err, errStoredBusy):
			// The body stopped before a stored list the caller's share
			// had no room for.
			reason = requestBusyReason
		case errors.Is(err, errStoredChanged):
			// The body stopped at a stored text that no longer reads; its
			// declared length keeps the cut body from passing as whole. The
			// caller sends the text again.
			outcome, reason = wire.ReplyOutcomeInvalid, storedUnknownReason
		case errors.Is(err, errStoredUnavailable):
			// The body stopped where a stored list stopped reading; its
			// declared length keeps the cut body from passing as whole.
			reason = storedUnavailableReason
		case errors.Is(err, errStoredLengthChanged):
			// The declared length was wrong for this body, which stopped
			// before its end; the length is forgotten and a retry counts
			// the list again.
			reason = storedLengthReason
		}
		r := failed(outcome, reason)
		return nil, &r
	}
	postResponse(ctx, resp)
	if resp.StatusCode != http.StatusOK {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBody+1))
		defer clear(body)
		//unchecked: cleanup before returning the more specific status-code error
		resp.Body.Close()
		// A chat with history that the host refuses as too large is the
		// chat's overflow, so the app compacts and carries on. Its newest
		// message alone compacts no further: that is content:too-large.
		if resp.StatusCode == http.StatusRequestEntityTooLarge && !history {
			r := failed(wire.ReplyOutcomeInvalid, imageTooLarge)
			return nil, &r
		}
		window, input, overflow := contextOverflow(body)
		if resp.StatusCode == http.StatusRequestEntityTooLarge || overflow && resp.StatusCode != http.StatusTooManyRequests {
			r := overflowed(window, input)
			return nil, &r
		}
		outcome := wire.ReplyOutcomeRefused
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			outcome = wire.ReplyOutcomeUnavailable
		}
		if diagnostic != nil && readErr == nil {
			*diagnostic = upstreamDiagnostic(body, headers)
		}
		r := failed(outcome, "upstream:"+strconv.Itoa(resp.StatusCode))
		return nil, &r
	}
	return resp, nil
}

const maxUpstreamErrorBody = 64 << 10

// upstreamDiagnostic projects provider error text for the owning caller.
// The provider can echo submitted credentials, including values whose
// spelling alone does not identify them as credentials.
func upstreamDiagnostic(raw []byte, headers map[string]string) string {
	if len(raw) > maxUpstreamErrorBody {
		return ""
	}
	var envelope struct {
		Error   json.RawMessage
		Message string
	}
	var message string
	if json.Unmarshal(raw, &envelope) == nil {
		message = envelope.Message
		if len(envelope.Error) > 0 {
			var nested struct{ Message string }
			if json.Unmarshal(envelope.Error, &nested) == nil && nested.Message != "" {
				message = nested.Message
			} else if message == "" {
				_ = json.Unmarshal(envelope.Error, &message)
			}
		}
	} else if json.Unmarshal(raw, &message) != nil {
		text := bytes.TrimSpace(raw)
		if len(text) > 0 && !bytes.ContainsRune([]byte("{[\""), rune(text[0])) &&
			utf8.Valid(text) && strings.HasPrefix(http.DetectContentType(text), "text/plain;") {
			message = string(text)
		}
	}
	return redact.LineWithSecrets(message, 1024, appliedCredentialValues(headers))
}

func appliedCredentialValues(headers map[string]string) []string {
	var values []string
	for name, value := range headers {
		if value == "" {
			continue
		}
		values = append(values, value)
		if strings.EqualFold(name, "Authorization") || strings.EqualFold(name, "Proxy-Authorization") {
			trimmed := strings.Trim(value, " \t")
			if separator := strings.IndexAny(trimmed, " \t"); separator >= 0 {
				values = append(values, strings.TrimLeft(trimmed[separator:], " \t"))
			}
		}
	}
	return values
}

// events reads server-sent events, calling fn with each event name and data
// until fn returns false or the body ends. It reports a read failure.
func events(body io.Reader, fn func(event, data string) bool) error {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	event := ""
	var data []string
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if len(data) > 0 && !fn(event, strings.Join(data, "\n")) {
				return nil
			}
			event, data = "", nil
		case strings.HasPrefix(line, ":"):
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if len(data) > 0 {
		fn(event, strings.Join(data, "\n"))
	}
	return nil
}

// streamBroken is the reply of a stream that ended before its terminal event.
func streamBroken(ctx context.Context, err error) wire.Reply {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) {
		return failed(wire.ReplyOutcomeCancelled, "caller")
	}
	return failed(wire.ReplyOutcomeUnavailable, cmp.Or(readCause(err), "upstream:stream"))
}

// readCause is the detail word an upstream body's read error names itself,
// such as a model host's part:proof_failed (storage STO-L10); "" for any
// other error.
func readCause(err error) string {
	var named interface{ ReadCause() string }
	if errors.As(err, &named) {
		return named.ReadCause()
	}
	return ""
}

// micros counts currency in millionths, rounded up. It accepts a bounded JSON
// decimal with at most 64 mantissa digits and an exponent in -30..30, using
// integer arithmetic. Invalid, negative and unrepresentable costs are absent.
func micros(n json.Number) (int64, bool) {
	s := string(n)
	if len(s) == 0 || len(s) > 80 || s[0] < '0' || s[0] > '9' {
		return 0, false
	}
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i > 1 && s[0] == '0' {
		return 0, false
	}
	digits, fractional := s[:i], 0
	if i < len(s) && s[i] == '.' {
		i++
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return 0, false
		}
		fractional = i - start
		digits += s[start:i]
	}
	if len(digits) > 64 {
		return 0, false
	}
	exponent := 0
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		sign := 1
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			if s[i] == '-' {
				sign = -1
			}
			i++
		}
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			exponent = exponent*10 + int(s[i]-'0')
			if exponent > 30 {
				return 0, false
			}
			i++
		}
		if i == start {
			return 0, false
		}
		exponent *= sign
	}
	if i != len(s) {
		return 0, false
	}
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		return 0, true
	}
	scale := exponent + 6 - fractional
	roundUp := false
	if scale >= 0 {
		if len(digits)+scale > 19 {
			return 0, false
		}
		digits += strings.Repeat("0", scale)
	} else {
		cut := len(digits) + scale
		if cut <= 0 {
			return 1, true
		}
		roundUp = strings.Trim(digits[cut:], "0") != ""
		digits = digits[:cut]
	}
	v, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return 0, false
	}
	if roundUp {
		if v == int64(^uint64(0)>>1) {
			return 0, false
		}
		v++
	}
	return v, true
}

// temperature spells thousandths as a JSON decimal number.
func temperature(t *wire.Temperature) json.Number {
	return json.Number(fmt.Sprintf("%d.%03d", t.Milli/1000, t.Milli%1000))
}
