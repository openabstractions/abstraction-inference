package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/client"
	router "github.com/openabstractions/abstraction-router/go"
)

// endingChat admits every request and ends it with one partial text part and
// the terminal result end.
type endingChat struct {
	nopChat
	end wire.ChatResult
}

func (*endingChat) StartV4(context.Context, inference.Subject, wire.RequestV4) wire.ChatAdmission {
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: "op", Model: model}
}
func (c *endingChat) ObserveV3(context.Context, inference.Subject, string, int64, int64, int64, int64) wire.ChatPage {
	end := c.end
	return wire.ChatPage{Outcome: wire.PageOutcomePage, AtEnd: true, Next: 2, Events: []wire.ChatEvent{
		{Sequence: 0, Kind: wire.ChatEventKindPart, Part: &wire.ChatPart{Block: 0, Kind: wire.ChatPartKindText, Text: "partial"}},
		{Sequence: 1, Kind: wire.ChatEventKindEnd, End: &end}}}
}

type errorEnvelope struct {
	Type  string `json:"type"`
	Error struct {
		Type    string `json:"type"`
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// chatError sends one chat request to the window's handler for path and
// returns the HTTP status and the error body, read from the response or from
// the stream's error event.
func chatError(t *testing.T, end wire.ChatResult, path string, stream bool) (int, errorEnvelope) {
	t.Helper()
	w := &Window{cfg: Config{Chat: &endingChat{end: end}}}
	body := `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}],"max_tokens":16`
	if stream {
		body += `,"stream":true`
	}
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body+"}"))
	rw := httptest.NewRecorder()
	b := fixedBound{inference.Subject{Account: "account", Program: "/apps/opencode"}}
	if path == "/v1/messages" {
		w.anthropicMessages(rw, r, b, Grant{})
	} else {
		w.openAIChat(rw, r, b, Grant{})
	}
	raw := rw.Body.String()
	if stream {
		raw = ""
		scanner := bufio.NewScanner(strings.NewReader(rw.Body.String()))
		previous := ""
		for scanner.Scan() {
			line, ok := strings.CutPrefix(scanner.Text(), "data: ")
			if ok && strings.Contains(line, `"error"`) {
				raw = line
				// Anthropic clients dispatch on the event name before reading data.
				if path == "/v1/messages" && previous != "event: error" {
					t.Errorf("%s: the error data follows %q, want event: error", path, previous)
				}
			}
			previous = scanner.Text()
		}
	}
	var env errorEnvelope
	if err := json.Unmarshal([]byte(raw), &env); err != nil {
		t.Fatalf("%s stream=%v: no error body in %q", path, stream, rw.Body.String())
	}
	return rw.Code, env
}

// A context overflow reaches an OpenAI-compatible or Anthropic client as a
// 400 invalid_request_error with the code context_length_exceeded, in a plain
// answer and in a stream's error event. The message names the window and the
// input when they are known and carries nothing else from the reason.
func TestAContextOverflowReachesTheClientAsAnInvalidRequest(t *testing.T) {
	cases := []struct {
		reason string
		want   []string
	}{
		{"upstream:context_length_exceeded:4096:8219", []string{"8219", "4096"}},
		{"upstream:context_length_exceeded:4096:0", []string{"4096"}},
		{"upstream:context_length_exceeded:0:8219", []string{"8219"}},
		{"upstream:context_length_exceeded:0:0", nil},
	}
	for _, c := range cases {
		for _, path := range []string{"/v1/chat/completions", "/v1/messages"} {
			for _, stream := range []bool{false, true} {
				code, env := chatError(t, wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: c.reason}, path, stream)
				if !stream && code != http.StatusBadRequest {
					t.Errorf("%s %s: status %d, want 400", c.reason, path, code)
				}
				if env.Type != "error" || env.Error.Type != "invalid_request_error" || env.Error.Code != "context_length_exceeded" {
					t.Errorf("%s %s stream=%v: body %+v", c.reason, path, stream, env)
				}
				if !strings.Contains(env.Error.Message, "exceeds the context window") || strings.Contains(env.Error.Message, "upstream") {
					t.Errorf("%s %s stream=%v: message %q", c.reason, path, stream, env.Error.Message)
				}
				for _, n := range c.want {
					if !strings.Contains(env.Error.Message, n) {
						t.Errorf("%s %s stream=%v: message %q does not name %s", c.reason, path, stream, env.Error.Message, n)
					}
				}
				if len(c.want) == 0 && strings.ContainsAny(env.Error.Message, "0123456789") {
					t.Errorf("%s %s stream=%v: message %q names an unknown number", c.reason, path, stream, env.Error.Message)
				}
			}
		}
	}
}

// A model server's other refusals keep INF-W7's 502 and the outcome word.
func TestAnotherUpstreamRefusalStaysABadGateway(t *testing.T) {
	for _, path := range []string{"/v1/chat/completions", "/v1/messages"} {
		code, env := chatError(t, wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: "upstream:500"}, path, false)
		if code != http.StatusBadGateway || env.Error.Code != "failed" || env.Error.Type != "api_error" {
			t.Errorf("%s: status %d body %+v", path, code, env)
		}
	}
}

type incompleteErrorChat struct{ endingChat }

func (c *incompleteErrorChat) ObserveV3WithServiceError(ctx context.Context, subject inference.Subject, id string, cursor, maxEvents, maxBytes, waitMS int64) (wire.ChatPage, wire.ServiceErrorCode) {
	page := c.ObserveV3(ctx, subject, id, cursor, maxEvents, maxBytes, waitMS)
	page.AtEnd = false
	return page, "unsupported"
}

func TestOpenAIIgnoresNativeCodeWithoutTerminalPage(t *testing.T) {
	chat := &incompleteErrorChat{endingChat{end: wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: "remote:uncertain"}}}
	w := &Window{cfg: Config{Chat: chat}}
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(hiBody+"}"))
	rw := httptest.NewRecorder()
	b := fixedBound{inference.Subject{Account: "account", Program: "/apps/opencode"}}
	w.openAIChat(rw, r, b, Grant{})
	var envelope errorEnvelope
	if err := json.Unmarshal(rw.Body.Bytes(), &envelope); err != nil || rw.Code != http.StatusBadGateway || envelope.Error.Code != "failed" {
		t.Fatalf("HTTP %d, body %s, error %v", rw.Code, rw.Body.String(), err)
	}
}

type nativeErrorLeaf struct {
	wire.ChatV3
	code   wire.ServiceErrorCode
	starts atomic.Int32
}

func (*nativeErrorLeaf) GetHistoryWindow() (wire.ChatHistoryRead, error) {
	window := &client.HistoryWindow{LogicalOwner: "fixture-leaf", HistoryEpoch: "native-fixture-epoch"}
	return wire.ChatHistoryRead{Outcome: wire.ChatHistoryOutcomeAvailable, Window: window}, nil
}

func (l *nativeErrorLeaf) Start(wire.RequestV3) (wire.ChatAdmission, error) {
	l.starts.Add(1)
	return wire.ChatAdmission{}, &wire.ServiceError{Code: l.code, Message: "private leaf detail"}
}

var nativeErrorSequence atomic.Uint64

func nativeErrorRoute(t *testing.T, leaf *nativeErrorLeaf, principal identity.User, program string) *router.Host {
	t.Helper()
	endpoint := listen.Endpoint(fmt.Sprintf("native-http-error-%d-%d", os.Getpid(), nativeErrorSequence.Add(1)))
	listener, err := listen.ListenFramed(endpoint, listen.Program)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := &wire.ChatV3Dispatcher{Handler: leaf}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			func() {
				defer conn.Close()
				call, err := listen.ReceiveFramed(t.Context(), conn, listen.Program, 1<<20)
				if err != nil {
					return
				}
				defer call.Close()
				reply, err := dispatch.ExchangeFrame(call.Frame)
				if err != nil {
					t.Error(err)
					return
				}
				// The test's end cancels a reply its caller has already read.
				if err := call.Reply(reply); err != nil && t.Context().Err() == nil {
					t.Error(err)
				}
			}()
		}
	}()
	t.Cleanup(func() { listener.Close(); <-done })
	host, err := router.NewNative("fixture-leaf", endpoint, listen.ServerExpectation{Principal: principal, Program: program}, []string{model}, []string{router.ProfileChat})
	if err != nil {
		t.Fatal(err)
	}
	return host
}

func TestOpenAINativeServiceErrorsUseIPCE2(t *testing.T) {
	if err := identity.CanEver(listen.Program); err != nil || runtime.GOOS == "darwin" {
		t.Skip("Program proof unavailable")
	}
	principal, err := identity.Self()
	if err != nil {
		t.Fatal(err)
	}
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		code     wire.ServiceErrorCode
		status   int
		wantCode string
		wantLog  bool
	}{
		{"fixture_new_service_error", http.StatusInternalServerError, "internal", true},
		{"unsupported", http.StatusNotImplemented, "unsupported", false},
	}
	for _, c := range cases {
		t.Run(string(c.code), func(t *testing.T) {
			leaf := &nativeErrorLeaf{code: c.code}
			host := nativeErrorRoute(t, leaf, principal, program)
			p, err := inference.New(inference.Config{Router: router.New(host), ChatLogicalOwner: "fixture-runtime",
				Decide: func(context.Context, inference.Subject, string, string) (string, error) { return "permitted", nil },
				Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
					return nil, "not_permitted"
				}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { p.Close() })
			subject := inference.Subject{Account: account(t), Program: program}
			var mu sync.Mutex
			var reports []string
			w, err := Listen("127.0.0.1:0", Config{Chat: p, Account: subject.Account,
				Bind: func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil },
				Keys: func(_ context.Context, got inference.Subject, key string) (Grant, string) {
					if got == subject && key == "oalk-fields" {
						return Grant{}, KeyVerified
					}
					return Grant{}, KeyUnknown
				},
				OnError: func(err error) {
					mu.Lock()
					defer mu.Unlock()
					reports = append(reports, err.Error())
				}})
			if err != nil {
				t.Fatal(err)
			}
			served := make(chan error, 1)
			go func() { served <- w.Serve(t.Context()) }()
			t.Cleanup(func() {
				if err := w.Close(); err != nil {
					t.Error(err)
				}
				if err := <-served; err != nil {
					t.Error(err)
				}
			})
			// Bound each real loopback request even if native Start is never reached.
			const requestBudget = 5 * time.Second
			httpClient := &http.Client{Timeout: requestBudget}
			defer httpClient.CloseIdleConnections()
			postNative := func(body string) (int, []byte) {
				t.Helper()
				req, err := http.NewRequest(http.MethodPost, "http://"+w.Addr().String()+"/v1/chat/completions", strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer oalk-fields")
				req.Header.Set("Content-Type", "application/json")
				resp, err := httpClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				raw, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Fatal(err)
				}
				return resp.StatusCode, raw
			}
			if status, _ := postNative(`{"model":`); status != http.StatusBadRequest || leaf.starts.Load() != 0 {
				t.Fatal("foreign parser advanced to native Start", status, leaf.starts.Load())
			}
			status, body := postNative(hiBody + "}")
			var envelope errorEnvelope
			if err := json.Unmarshal(body, &envelope); err != nil || status != c.status ||
				envelope.Error.Code != c.wantCode || envelope.Error.Message != "the inference provider did not complete the request" ||
				leaf.starts.Load() != 1 {
				t.Fatalf("HTTP %d, Start count %d, body %s, error %v", status, leaf.starts.Load(), body, err)
			}
			status, body = postNative(hiBody + `,"stream":true}`)
			stream := string(body)
			if status != http.StatusOK || leaf.starts.Load() != 2 || !strings.Contains(stream, `"code":"failed"`) ||
				!strings.Contains(stream, `"message":"failed: remote:uncertain"`) || !strings.HasSuffix(stream, "data: [DONE]\n\n") ||
				strings.Contains(stream, string(c.code)) || strings.Contains(stream, "private leaf detail") {
				t.Fatalf("stream HTTP %d, Start count %d, body %s", status, leaf.starts.Load(), stream)
			}
			mu.Lock()
			defer mu.Unlock()
			if c.wantLog && (len(reports) != 1 || reports[0] != "gateway: unrecognized native chat service error") ||
				!c.wantLog && len(reports) != 0 {
				t.Fatalf("gateway diagnostics: %q", reports)
			}
		})
	}
}

// The overflow answer is decided once for every route that answers a refused
// reply, embeddings included.
func TestRefusalAnswersAnOverflowOnEveryRoute(t *testing.T) {
	got := refusalOf("refused", "upstream:context_length_exceeded:8192:9000")
	if got.status != http.StatusBadRequest || got.code != "context_length_exceeded" {
		t.Fatalf("refusal %+v", got)
	}
	for _, malformed := range []string{"upstream:context_length_exceeded:", "upstream:context_length_exceeded:a:b", "upstream:context_length_exceeded:1:2:3", "upstream:context_length_exceeded:-1:2"} {
		if got := refusalOf("refused", malformed); got.status != http.StatusBadGateway || got.code != "refused" {
			t.Errorf("%q: refusal %+v", malformed, got)
		}
	}
	for _, outcome := range []string{"invalid", "unavailable", "failed", "unsupported"} {
		if got := refusalOf(outcome, "upstream:context_length_exceeded:0:0"); got.status != http.StatusBadRequest || got.code != "context_length_exceeded" {
			t.Errorf("an overflow under %s: %+v", outcome, got)
		}
	}
}

// A tool call or a picture over its own bound is the client's invalid
// request, in words that name it. Neither reads as a context overflow, which
// a client answers by compacting.
func TestRefusalNamesAToolCallOrPictureOverItsBound(t *testing.T) {
	for reason, words := range map[string]string{
		"tool_call:too_large:32768": "This local model's engine takes tool calls of up to 32 KiB. Ask for the file in smaller parts, or choose another model.",
		"content:too-large":         "A message or picture in this chat is too large to send.",
	} {
		for _, end := range []refusal{
			admissionRefusal(wire.ChatAdmission{Outcome: wire.ChatStartOutcomeInvalid, Reason: reason}, "m", nil),
			resultRefusal(&wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: reason}),
		} {
			if end.status != http.StatusBadRequest || end.code != "invalid" || end.message != words {
				t.Errorf("%s: %+v", reason, end)
			}
		}
	}
}

// A chat with a picture for a paired computer before 0.9.1 reads as a
// sentence that names that computer.
func TestRefusalNamesAPairedComputerWithoutPictures(t *testing.T) {
	const words = "Studio can't receive pictures from this computer yet. Update OpenAbstractions there."
	for _, end := range []refusal{
		admissionRefusal(wire.ChatAdmission{Outcome: wire.ChatStartOutcomeUnsupported, Reason: pairedPicturesReason + "Studio"}, "m", nil),
		resultRefusal(&wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: pairedPicturesReason + "Studio"}),
	} {
		if end.status != http.StatusBadRequest || end.message != words {
			t.Errorf("%+v", end)
		}
	}
}
