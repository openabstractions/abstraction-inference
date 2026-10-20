package gateway

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
	router "github.com/openabstractions/abstraction-router/go"
)

// loadingWindow is the fields window over a provider whose model takes
// loading to prepare: it reports the loading phase, then holds the request
// for hold before the model server is asked.
func loadingWindow(t *testing.T, hold time.Duration) *fixture {
	t.Helper()
	const program = "/apps/loading-client"
	subject := inference.Subject{Account: account(t), Program: program}
	f := setupLoading(t, func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil },
		func(ctx context.Context, _ *router.Host, _ string) inference.ExecutionPreparation {
			inference.ReportExecutionProgress(ctx, "loading")
			select {
			case <-time.After(hold):
			case <-ctx.Done():
			}
			return inference.ExecutionPreparation{Ready: true}
		})
	f.grant("oalk-fields", program, true)
	saved := streamWaitMS
	streamWaitMS = 100
	t.Cleanup(func() { streamWaitMS = saved })
	return f
}

// A stream whose model is still loading carries the load's progress as SSE
// comments on the OpenAI wire and ping events on the Anthropic wire, repeated
// after each silent wait until the first output, then the answer (INF-W12).
func TestAStreamCarriesLoadProgressUntilTheFirstOutput(t *testing.T) {
	f := loadingWindow(t, time.Second)
	code, raw := post(t, f, "/v1/chat/completions", hiBody+`,"stream":true}`)
	body := string(raw)
	first := strings.Index(body, "Hello")
	if code != http.StatusOK || first < 0 || !strings.HasSuffix(body, "data: [DONE]\n\n") {
		t.Fatalf("openai stream: %d %q", code, body)
	}
	if n := strings.Count(body[:first], "\n: loading\n\n"); n < 2 {
		t.Fatalf("openai stream carried %d progress comments before its output, want the load's phase repeated: %q", n, body)
	}
	if strings.Contains(body[first:], ": loading") {
		t.Fatalf("progress after the first output: %q", body)
	}

	code, raw = post(t, f, "/v1/messages", hiBody+`,"max_tokens":16,"stream":true}`)
	body = string(raw)
	first = strings.Index(body, "event: content_block_start")
	if code != http.StatusOK || first < 0 || !strings.Contains(body, `"text":"window"`) || !strings.HasSuffix(body, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n") {
		t.Fatalf("anthropic stream: %d %q", code, body)
	}
	if !strings.HasPrefix(body, "event: message_start\n") {
		t.Fatalf("anthropic stream does not start with message_start: %q", body)
	}
	if n := strings.Count(body[:first], "event: ping\ndata: {\"type\":\"ping\"}\n\n"); n < 2 {
		t.Fatalf("anthropic stream carried %d pings before its output: %q", n, body)
	}
}

// A thinking model's reasoning reaches an OpenAI client as reasoning_content,
// streamed and plain, with its reasoning token count, and an Anthropic
// client as a thinking block ahead of the text; never as answer text
// (INF-Q8).
func TestReasoningReachesBothWiresApartFromTheAnswer(t *testing.T) {
	f := fieldsWindow(t)
	think := `{"model":"` + model + `","messages":[{"role":"user","content":"think first"}]`

	code, out := postChat(t, f, think+`}`)
	choice := out["choices"].([]any)[0].(map[string]any)
	message := choice["message"].(map[string]any)
	usage := out["usage"].(map[string]any)
	if code != http.StatusOK || message["content"] != "Thought through" || message["reasoning_content"] != "Weighing it." ||
		usage["completion_tokens_details"].(map[string]any)["reasoning_tokens"] != 4.0 || out["model"] != model {
		t.Fatalf("plain: %d %v", code, out)
	}

	code, raw := post(t, f, "/v1/chat/completions", think+`,"stream":true}`)
	var reasoning, text strings.Builder
	for _, line := range strings.Split(string(raw), "\n") {
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok || data == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			t.Fatalf("chunk %q: %v", data, err)
		}
		for _, c := range chunk.Choices {
			reasoning.WriteString(c.Delta.ReasoningContent)
			text.WriteString(c.Delta.Content)
		}
	}
	if code != http.StatusOK || reasoning.String() != "Weighing it." || text.String() != "Thought through" {
		t.Fatalf("stream: %d reasoning %q text %q from %s", code, reasoning.String(), text.String(), raw)
	}

	code, raw = post(t, f, "/v1/messages", think+`,"max_tokens":64}`)
	var msg struct {
		Content []map[string]any `json:"content"`
	}
	if err := json.Unmarshal(raw, &msg); err != nil || code != http.StatusOK || len(msg.Content) != 2 ||
		msg.Content[0]["type"] != "thinking" || msg.Content[0]["thinking"] != "Weighing it." ||
		msg.Content[1]["type"] != "text" || msg.Content[1]["text"] != "Thought through" {
		t.Fatalf("anthropic plain: %d %s", code, raw)
	}

	code, raw = post(t, f, "/v1/messages", think+`,"max_tokens":64,"stream":true}`)
	body := string(raw)
	thinking := strings.Index(body, `"content_block":{"thinking":"","type":"thinking"}`)
	answer := strings.Index(body, `"content_block":{"text":"","type":"text"}`)
	if code != http.StatusOK || thinking < 0 || answer < thinking || !strings.Contains(body, `"thinking":"Weighing "`) ||
		strings.Count(body, "event: content_block_stop") != 2 || !strings.Contains(body, `"text":"Thought through"`) {
		t.Fatalf("anthropic stream: %d %s", code, body)
	}
}

// The Anthropic surface carries top_p and thinking, accepts metadata as
// bookkeeping, and refuses a field it cannot honour naming it. A signed
// thinking block the client returns is history for the server that signed
// it: chat@3 replay, which the provider omits and audits for this
// OpenAI-compatible server.
func TestAnthropicFieldsPassThroughOrAreRefused(t *testing.T) {
	f := fieldsWindow(t)
	logged := captureLog(t)
	code, raw := post(t, f, "/v1/messages", hiBody+`,"max_tokens":16,"top_p":0.5,"metadata":{"user_id":"u-1"},"thinking":{"type":"disabled"}}`)
	if code != http.StatusOK || !strings.Contains(string(raw), "Hello from the window") {
		t.Fatalf("served: %d %s", code, raw)
	}
	if sent := sentUpstream(t, f); sent["top_p"] != 0.5 {
		t.Fatalf("top_p sent upstream: %v", sent)
	}
	if !strings.Contains(logged.String(), "ignored bookkeeping fields: metadata") || strings.Contains(logged.String(), "u-1") {
		t.Fatalf("log %q", logged.String())
	}

	chats := f.up.chats.Load()
	code, raw = post(t, f, "/v1/messages", hiBody+`,"max_tokens":16,"top_k":5,"service_tier":"auto"}`)
	if code != http.StatusBadRequest || !strings.Contains(string(raw), "service_tier, top_k are not supported") || f.up.chats.Load() != chats {
		t.Fatalf("refused: %d %s", code, raw)
	}

	history := `{"model":"` + model + `","max_tokens":16,"messages":[{"role":"user","content":"hi"},` +
		`{"role":"assistant","content":[{"type":"thinking","thinking":"Plan.","signature":"c2lnbmVk"},{"type":"text","text":"Hello"}]},` +
		`{"role":"user","content":"again"}]}`
	code, raw = post(t, f, "/v1/messages", history)
	if code != http.StatusOK {
		t.Fatalf("replayed thinking: %d %s", code, raw)
	}
	omitted := false
	for _, r := range f.logged() {
		omitted = omitted || (r.Outcome == "seal_omitted" && r.Reason == "incompatible_origin")
	}
	if !omitted {
		t.Fatalf("the returned thinking block was not carried as replay: %+v", f.logged())
	}
	if strings.Contains(sentUpstream(t, f)["messages"].([]any)[1].(map[string]any)["content"].(string), "Plan.") {
		t.Fatal("public thinking reached the model server as content")
	}
}

func TestAnthropicCacheMarkersTrackNormalizedRequest(t *testing.T) {
	const marker = `{"type":"ephemeral","ttl":"1h"}`
	var input antRequest
	raw := `{"model":"` + model + `","system":[{"type":"text","text":"system","cache_control":` + marker + `}],` +
		`"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"call","content":"result","cache_control":` + marker + `},` +
		`{"type":"text","text":"after","cache_control":` + marker + `}]}],` +
		`"tools":[{"name":"lookup","input_schema":{"type":"object"},"cache_control":` + marker + `}]}`
	if err := json.Unmarshal([]byte(raw), &input); err != nil {
		t.Fatal(err)
	}
	request, _, err := fromAnthropic(input)
	if err != nil {
		t.Fatal(err)
	}
	const key = "anthropic/cache_control"
	if got := request.Content.RequiredExtensions; len(got) != 1 || got[0] != key {
		t.Fatalf("cache markers were not required: %v", got)
	}
	want := `{"messages":{"0":{"0":` + marker + `},"1":{"0":` + marker + `},"2":{"0":` + marker + `}},"tools":{"0":` + marker + `}}`
	if request.Content.Extensions[key] != want {
		t.Fatalf("cache markers moved during translation: %s", request.Content.Extensions[key])
	}

	f := fieldsWindow(t)
	incompatible := `{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"text","text":"hi","cache_control":` + marker + `}]}]}`
	status, body := post(t, f, "/v1/messages", incompatible)
	if status != http.StatusNotImplemented || !strings.Contains(string(body), "cache_control") || f.up.chats.Load() != 0 {
		t.Fatalf("incompatible host received the marked request: %d %s", status, body)
	}
}
