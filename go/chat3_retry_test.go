package inference

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

func TestChat3RetryAfterHTTPFormsUseSourceClockAndBound(t *testing.T) {
	now := time.Date(2026, 11, 2, 12, 0, 0, 500000, time.UTC)
	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"2", 2000}, {" 3 ", 3000}, {"86401", 86400000}, {strings.Repeat("9", 100), 86400000},
		{now.Add(3 * time.Second).UTC().Format(http.TimeFormat), 3000},
		{now.Add(48 * time.Hour).UTC().Format(http.TimeFormat), 86400000},
		{"", 0}, {"0", 0}, {"-1", 0}, {"+1", 0}, {"1.5", 0}, {"2, 3", 0}, {"tomorrow", 0},
		{now.Add(-time.Second).UTC().Format(http.TimeFormat), 0},
	} {
		t.Run(tc.value, func(t *testing.T) {
			got := chat3RetryAfter(tc.value, func() time.Time { return now })
			if tc.want == 0 {
				if got != nil {
					t.Fatalf("unexpected hint %d", *got)
				}
				return
			}
			if got == nil || *got != tc.want {
				t.Fatalf("hint %v want %d", got, tc.want)
			}
		})
	}
}

func TestChat3RetryAfterActualResponseOnlyUnavailableNoRetry(t *testing.T) {
	now := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	for _, origin := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages, "anthropic-opaque"} {
		for _, tc := range []struct {
			name         string
			status       int
			header, body string
			want         int64
		}{
			{"rate", 429, "2", "busy", 2000},
			{"date", 503, now.Add(5 * time.Second).Format(http.TimeFormat), "busy", 5000},
			{"capped", 500, "999999999999999999999", "busy", 86400000},
			{"invalid", 503, "not-a-duration", "busy", 0},
			{"absent", 503, "", "busy", 0},
			{"authentication", 401, "2", "denied", 0},
			{"authority", 403, "2", "denied", 0},
			{"budget", 402, "2", "payment required", 0},
			{"invalid-request", 400, "2", "bad request", 0},
			{"refined-context", 503, "2", `{"error":{"code":"context_length_exceeded","message":"maximum context length exceeded"}}`, 0},
			{"successful", 200, "2", "", 0},
		} {
			t.Run(origin+"/"+tc.name, func(t *testing.T) {
				var calls atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					if r.Header.Get("X-API-Key") != "fixture" || r.Header.Get("Accept") != "text/event-stream" {
						t.Error("request headers changed")
					}
					w.Header().Set("Retry-After", tc.header)
					w.WriteHeader(tc.status)
					if tc.status != 200 {
						fmt.Fprint(w, tc.body)
						return
					}
					if origin == router.WireOpenAICompatible {
						fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
					} else {
						fmt.Fprint(w, "data: {\"type\":\"message_stop\"}\n\n")
					}
				}))
				defer server.Close()
				ctx := context.Background()
				req := wire.Request{}
				if origin == "anthropic-opaque" {
					req.Messages = []wire.Message{{Role: wire.RoleAssistant, Parts: []wire.Part{{Kind: wire.PartKindText, Text: "prior answer"}}}}
					ctx = withChat3Replay(ctx, []wire.ChatMessage{{Role: wire.RoleAssistant, Reasoning: []wire.ChatReplay{{Seal: wire.ReasoningSeal{Origin: router.WireAnthropicMessages, Bytes: []byte(`{"type":"redacted_thinking","data":"opaque"}`)}}}}}, false, nil)
				}
				sink := chat3Sink{Now: func() time.Time { return now }}
				host := &router.Host{Base: server.URL, Chat: "/chat"}
				headers := map[string]string{"X-API-Key": "fixture"}
				var result chat3UpstreamResult
				if origin == router.WireOpenAICompatible {
					result = runChat3OpenAI(ctx, server.Client(), host, "m", req, nil, nil, nil, headers, sink)
				} else {
					result = runChat3Anthropic(ctx, server.Client(), host, "m", req, nil, nil, nil, headers, sink)
				}
				if calls.Load() != 1 {
					t.Fatalf("automatic retry: %d calls", calls.Load())
				}
				if tc.want == 0 {
					if result.RetryAfterMs != nil {
						t.Fatalf("unexpected hint %+v", result)
					}
				} else if result.RetryAfterMs == nil || *result.RetryAfterMs != tc.want {
					t.Fatalf("result %+v want %d", result, tc.want)
				}
			})
		}
	}
}

func TestChat3RetryObserverLeavesLegacyPostReplyUnchanged(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(503)
	}))
	defer server.Close()
	response, reply := post(context.Background(), server.Client(), server.URL, map[string]any{"model": "m"}, nil, true)
	if response != nil || reply == nil || reply.Outcome != wire.ReplyOutcomeUnavailable || reply.Reason != "upstream:503" || calls.Load() != 1 {
		t.Fatalf("legacy result %+v calls %d", reply, calls.Load())
	}
}

func TestChat3UpstreamDiagnosticReachesOnlyOwningCaller(t *testing.T) {
	const (
		opaque  = "fixtureOpaque"
		version = "fixtureVersionValue"
		proxy   = "fixtureProxyValue"
	)
	for _, origin := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages} {
		t.Run(origin, func(t *testing.T) {
			f := setup(t, origin, func(cfg *Config) {
				apply := cfg.Apply
				cfg.Apply = func(ctx context.Context, subject Subject, consumer, name, target string) (map[string]string, string) {
					headers, outcome := apply(ctx, subject, consumer, name, target)
					if outcome == "applied" {
						headers["X-Fixture"] = opaque
						headers["X-Fixture-Words"] = "fixture\twords"
						headers["anthropic-version"] = version
						headers["Proxy-Authorization"] = "  Basic\t  " + proxy
					}
					return headers, outcome
				}
			})
			f.up.chatStatus = http.StatusBadRequest
			f.up.chatBody = `{"error":{"message":"Provider declined this input. Echoed ` + secret + `, ` + opaque +
				`, fixture\u200bOpaque, fixture  words, ` + version + ` and ` + proxy + `","internal":"private metadata"}}`
			client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
			request := chat3HostedRequest(t, client)
			if origin == router.WireAnthropicMessages {
				request.Content.Credential = "anthropic"
			}
			start, err := client.Start(request)
			if err != nil || start.Outcome != wire.ChatStartOutcomeAccepted {
				t.Fatalf("admission %+v %v", start, err)
			}
			select {
			case <-f.provider.visible(caller, start.Request).finished:
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
			page, err := client.Observe(start.Request, 0, 256, 65536, 0)
			if err != nil || !page.AtEnd || len(page.Events) == 0 {
				t.Fatalf("terminal page %+v %v", page, err)
			}
			end := page.Events[len(page.Events)-1].End
			want := "upstream:400: Provider declined this input. Echoed [redacted], [redacted], [redacted], [redacted], [redacted] and [redacted]"
			if end == nil || end.Outcome != wire.ChatResultOutcomeFailed || end.Cause != want {
				t.Fatalf("caller diagnostic %+v", end)
			}
			posts := f.up.posts()
			if len(posts) != 1 || posts[0].header.Get("anthropic-version") != version || posts[0].header.Get("Proxy-Authorization") != "Basic\t  "+proxy {
				t.Fatal("the fixture did not apply both credentials to the upstream request")
			}
			foreign := caller
			foreign.Program = `C:\apps\other.exe`
			other := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, foreign, t.Context()}})
			denied, err := other.Observe(start.Request, 0, 256, 65536, 0)
			if err != nil || denied.Outcome != wire.PageOutcomeUnknown || len(denied.Events) != 0 {
				t.Fatalf("another caller observed the terminal page: %+v %v", denied, err)
			}
			records := f.waitLogged(t, 1)
			if records[len(records)-1].Reason != "upstream:400" {
				t.Fatalf("the caller's diagnostic entered the journal: %+v", records)
			}
		})
	}
}

func TestChat3AnthropicStreamErrorRedactsOverlappingAppliedKeys(t *testing.T) {
	const echo = `prefix-sensitive\u200b-tail`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"Saw %s in request\"}}\n\n", echo)
	}))
	defer server.Close()
	headers := map[string]string{"x-api-key": "prefix-sensitive", "Authorization": "Bearer sensitive-tail"}
	host := &router.Host{Base: server.URL, Chat: "/chat"}
	result := runChat3Anthropic(t.Context(), server.Client(), host, "m", wire.Request{}, nil, nil, nil, headers, chat3Sink{})
	if result.Cause != "upstream:error" || result.Diagnostic != "Saw [redacted] in request" {
		t.Fatalf("caller reason did not redact overlapping credentials: %+v", result)
	}
}
