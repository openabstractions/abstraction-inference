package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
	router "github.com/openabstractions/abstraction-router/go"
)

// fieldsWindow is the fixture window over the real provider and the fake
// Ollama host, with every connection bound to one permitted program.
func fieldsWindow(t *testing.T) *fixture {
	t.Helper()
	const program = "/apps/fields-client"
	subject := inference.Subject{Account: account(t), Program: program}
	f := setup(t, func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil })
	f.grant("oalk-fields", program, true)
	return f
}

// post sends one body to path and returns the status and the raw response.
func post(t *testing.T, f *fixture, path, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, f.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer oalk-fields")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

// postChat sends one chat completions body and returns the status and the
// decoded response.
func postChat(t *testing.T, f *fixture, body string) (int, map[string]any) {
	t.Helper()
	code, raw := post(t, f, "/v1/chat/completions", body)
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("status %d, body %q is not JSON", code, raw)
	}
	return code, out
}

// sentUpstream is the last chat request body the fake host received.
func sentUpstream(t *testing.T, f *fixture) map[string]any {
	t.Helper()
	last, _ := f.up.last.Load().(string)
	var sent map[string]any
	if err := json.Unmarshal([]byte(last), &sent); err != nil {
		t.Fatalf("upstream body %q: %v", last, err)
	}
	return sent
}

// captureLog collects the standard logger's output for one test; serve
// routes it to the host log.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var out bytes.Buffer
	saved, flags := log.Writer(), log.Flags()
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(saved); log.SetFlags(flags) })
	return &out
}

const hiBody = `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}]`

func TestOpenAIGatewayLeavesUnsetMaxTokensToProvider(t *testing.T) {
	f := fieldsWindow(t)
	status, body := postChat(t, f, hiBody+"}")
	if status != http.StatusOK {
		t.Fatalf("chat status %d: %+v", status, body)
	}
	if sent := sentUpstream(t, f); sent["max_tokens"] != nil {
		t.Fatalf("gateway invented max_tokens: %+v", sent)
	}
}

const toolsBody = `{"model":"` + model + `","messages":[{"role":"user","content":"edit a.py"}],` +
	`"tools":[{"type":"function","function":{"name":"replace_lines","parameters":{"type":"object","properties":{}}}}]`

// served reports a 200 whose first choice says "Hello from the window".
func served(code int, out map[string]any) bool {
	choices, _ := out["choices"].([]any)
	if code != http.StatusOK || len(choices) != 1 {
		return false
	}
	message, _ := choices[0].(map[string]any)["message"].(map[string]any)
	return message["content"] == "Hello from the window"
}

// tool_choice "required" or a named function travels as chat@3's tool
// choice; a model that does not declare it is refused 501 by the provider,
// and the answer names the client's field and the model.
func TestToolChoiceTheModelDoesNotDeclareIsRefusedNamingTheField(t *testing.T) {
	f := fieldsWindow(t)
	for _, choice := range []string{`"required"`, `{"type":"function","function":{"name":"replace_lines"}}`} {
		code, out := postChat(t, f, toolsBody+`,"tool_choice":`+choice+`}`)
		e, _ := out["error"].(map[string]any)
		message, _ := e["message"].(string)
		if code != http.StatusNotImplemented || e["type"] != "invalid_request_error" || e["code"] != "unsupported" ||
			!strings.HasPrefix(message, "tool_choice is not supported by the model \""+model+"\"") {
			t.Fatalf("%s: status %d body %v", choice, code, out)
		}
		records := f.waitLogged(t, 1)
		last := records[len(records)-1]
		if last.Reason != "feature:tool-choice" || last.Route != inference.RouteWindow {
			t.Fatalf("%s: record %+v", choice, last)
		}
	}
	if f.up.chats.Load() != 0 {
		t.Fatalf("a refused tool_choice reached the model server %d times", f.up.chats.Load())
	}
}

// A strict tool and parallel_tool_calls true are refused 501 for a model that
// does not declare tools_strict or tools_parallel, naming the client's field
// and the model; nothing reaches the model server.
func TestStrictAndParallelToolsTheModelDoesNotDeclareAreRefusedNamingTheField(t *testing.T) {
	f := fieldsWindow(t)
	strictBody := `{"model":"` + model + `","messages":[{"role":"user","content":"edit a.py"}],` +
		`"tools":[{"type":"function","function":{"name":"replace_lines","strict":true,"parameters":{"type":"object","properties":{}}}}]}`
	cases := []struct{ body, field, reason string }{
		{strictBody, "tools[].function.strict", "feature:strict-tools"},
		{toolsBody + `,"parallel_tool_calls":true}`, "parallel_tool_calls", "feature:parallel-tools"},
	}
	for _, c := range cases {
		code, out := postChat(t, f, c.body)
		e, _ := out["error"].(map[string]any)
		message, _ := e["message"].(string)
		if code != http.StatusNotImplemented || e["code"] != "unsupported" || !strings.HasPrefix(message, c.field+" is not supported by the model \""+model+"\"") {
			t.Fatalf("%s: status %d body %v", c.field, code, out)
		}
		records := f.waitLogged(t, 1)
		if last := records[len(records)-1]; last.Reason != c.reason {
			t.Fatalf("%s: record %+v", c.field, last)
		}
	}
	if f.up.chats.Load() != 0 {
		t.Fatalf("a refused tool feature reached the model server %d times", f.up.chats.Load())
	}
}

// A model that declares tools_required, tools_parallel and tools_strict
// (architect ruling 2026-11-22 review, ruling 4) gets what OpenCode and
// other OpenAI clients send: tool_choice "required" or a named function,
// parallel_tool_calls true and a strict tool all reach the model server as
// sent, and the tool call comes back.
func TestToolFeaturesTheModelDeclaresReachTheModelServer(t *testing.T) {
	const program = "/apps/fields-client"
	yes := true
	f := setupDeclaring(t, func(net.Conn, time.Time) (Bound, error) {
		return fixedBound{inference.Subject{Account: account(t), Program: program}}, nil
	}, nil, &router.ModelCapabilities{Tools: &yes, ToolsRequired: &yes, ToolsParallel: &yes, ToolsStrict: &yes})
	f.grant("oalk-fields", program, true)
	strictTools := `{"model":"` + model + `","messages":[{"role":"user","content":"edit a.py"}],` +
		`"tools":[{"type":"function","function":{"name":"replace_lines","strict":true,"parameters":{"type":"object","properties":{},"additionalProperties":false}}}]`
	for _, c := range []struct {
		choice string
		want   any
	}{
		{`"required"`, "required"},
		{`{"type":"function","function":{"name":"replace_lines"}}`, map[string]any{"type": "function", "function": map[string]any{"name": "replace_lines"}}},
	} {
		code, out := postChat(t, f, strictTools+`,"tool_choice":`+c.choice+`,"parallel_tool_calls":true}`)
		choices, _ := out["choices"].([]any)
		if code != http.StatusOK || len(choices) != 1 || choices[0].(map[string]any)["finish_reason"] != "tool_calls" {
			t.Fatalf("%s: status %d body %v", c.choice, code, out)
		}
		sent := sentUpstream(t, f)
		tools, _ := sent["tools"].([]any)
		if len(tools) != 1 || tools[0].(map[string]any)["function"].(map[string]any)["strict"] != true {
			t.Fatalf("%s: tools sent upstream %v", c.choice, sent["tools"])
		}
		if fmt.Sprint(sent["tool_choice"]) != fmt.Sprint(c.want) || sent["parallel_tool_calls"] != true {
			t.Fatalf("%s: tool_choice %v parallel_tool_calls %v sent upstream", c.choice, sent["tool_choice"], sent["parallel_tool_calls"])
		}
	}
}

// tool_choice "none" withholds the tools from the model, and "auto" keeps
// them.
func TestToolChoiceAutoAndNoneAreServed(t *testing.T) {
	f := fieldsWindow(t)
	code, out := postChat(t, f, toolsBody+`,"tool_choice":"none"}`)
	if !served(code, out) || out["choices"].([]any)[0].(map[string]any)["finish_reason"] != "stop" {
		t.Fatalf("tool_choice none: status %d body %v", code, out)
	}
	code, out = postChat(t, f, toolsBody+`,"tool_choice":"auto"}`)
	choice := out["choices"].([]any)[0].(map[string]any)
	if code != http.StatusOK || choice["finish_reason"] != "tool_calls" {
		t.Fatalf("tool_choice auto: status %d body %v", code, out)
	}
	if sent := sentUpstream(t, f); sent["tool_choice"] != "auto" {
		t.Fatalf("tool_choice sent upstream: %v", sent)
	}
}

// The sampling fields reach the model server as numbers through chat@3's
// required sampling extensions (ruling 4); nothing is logged.
func TestSamplingFieldsReachTheModelServer(t *testing.T) {
	f := fieldsWindow(t)
	logged := captureLog(t)
	code, out := postChat(t, f, hiBody+`,"top_p":0.31415,"seed":271828,"presence_penalty":0.5,"frequency_penalty":-0.25,"temperature":0.2}`)
	if !served(code, out) {
		t.Fatalf("status %d body %v", code, out)
	}
	sent := sentUpstream(t, f)
	for field, want := range map[string]float64{"top_p": 0.31415, "seed": 271828, "presence_penalty": 0.5, "frequency_penalty": -0.25, "temperature": 0.2} {
		if got, ok := sent[field].(float64); !ok || got != want {
			t.Fatalf("%s sent upstream as %#v, want %v: %v", field, sent[field], want, sent)
		}
	}
	if logged.Len() != 0 {
		t.Fatalf("modeled fields logged: %q", logged.String())
	}
	if code, out := postChat(t, f, hiBody+`,"seed":1.5}`); code != http.StatusBadRequest || out["error"].(map[string]any)["code"] != "invalid" {
		t.Fatalf("a fractional seed: status %d body %v", code, out)
	}
}

// A field the gateway cannot honour is refused 400 before admission, naming
// every such field; nothing reaches the model server and the refusal is
// recorded. A field set to null, or to the value that asks for nothing, is
// absent.
func TestFieldsTheGatewayCannotHonourAreRefusedNamingThem(t *testing.T) {
	f := fieldsWindow(t)
	cases := []struct{ body, says, reason string }{
		{hiBody + `,"logit_bias":{"50256":-100},"top_k":40}`, "logit_bias, top_k are not supported", "field:logit_bias,top_k"},
		{hiBody + `,"logprobs":true}`, "logprobs is not supported", "field:logprobs"},
		{hiBody + `,"n":2}`, "n other than 1 is not supported", "field:n other than 1"},
		{hiBody + `,"response_format":{"type":"grammar"}}`, `response_format "grammar" is not supported`, `field:response_format "grammar"`},
		{`{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]}]}`, "image_url with a remote URL is not supported", "field:image_url with a remote URL"},
	}
	for _, c := range cases {
		code, out := postChat(t, f, c.body)
		e, _ := out["error"].(map[string]any)
		message, _ := e["message"].(string)
		if code != http.StatusBadRequest || e["code"] != "unsupported" || !strings.HasPrefix(message, c.says) {
			t.Fatalf("%s: status %d body %v", c.body, code, out)
		}
		records := f.waitLogged(t, 1)
		if last := records[len(records)-1]; last.Outcome != "unsupported" || last.Reason != c.reason || last.Route != inference.RouteWindow {
			t.Fatalf("%s: record %+v", c.body, last)
		}
	}
	if f.up.chats.Load() != 0 {
		t.Fatalf("a refused request reached the model server %d times", f.up.chats.Load())
	}
	code, out := postChat(t, f, hiBody+`,"logit_bias":null,"top_k":null,"logprobs":false,"top_logprobs":0,"n":1,"stop":null,"tools":null}`)
	if !served(code, out) {
		t.Fatalf("absent and empty fields: status %d body %v", code, out)
	}
}

// The bookkeeping fields user, metadata and store are served without them,
// and one log line per request names them without their values.
func TestBookkeepingFieldsAreServedAndNamedInOneLogLine(t *testing.T) {
	f := fieldsWindow(t)
	logged := captureLog(t)
	code, out := postChat(t, f, hiBody+`,"user":"u-271828","metadata":{"ticket":"31415"},"store":true}`)
	if !served(code, out) {
		t.Fatalf("status %d body %v", code, out)
	}
	lines := strings.Split(strings.TrimSpace(logged.String()), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], "ignored bookkeeping fields: metadata, store, user") || !strings.Contains(lines[0], "/apps/fields-client") {
		t.Fatalf("log lines %q", lines)
	}
	for _, value := range []string{"271828", "31415", "true"} {
		if strings.Contains(lines[0], value) {
			t.Fatalf("log line %q carries the value %s", lines[0], value)
		}
	}
	if sent := sentUpstream(t, f); sent["user"] != nil || sent["metadata"] != nil || sent["store"] != nil {
		t.Fatalf("bookkeeping reached the model server: %v", sent)
	}
}

// response_format json_object reaches the model server as the schema every
// JSON object meets. A reasoning_effort outside chat@3's words travels as the
// host's own required extension openai/reasoning_effort, which the
// OpenAI-compatible wire carries; one of chat@3's words is its reasoning
// option, which serves a model without a reasoning control unchanged
// (INF-Q10).
func TestJSONObjectAndReasoningEffortReachTheModelServer(t *testing.T) {
	f := fieldsWindow(t)
	code, out := postChat(t, f, hiBody+`,"response_format":{"type":"json_object"},"reasoning_effort":"minimal"}`)
	if !served(code, out) {
		t.Fatalf("status %d body %v", code, out)
	}
	sent := sentUpstream(t, f)
	format, _ := sent["response_format"].(map[string]any)
	schema, _ := format["json_schema"].(map[string]any)
	if format["type"] != "json_schema" || schema["schema"].(map[string]any)["type"] != "object" {
		t.Fatalf("response_format sent upstream: %v", sent)
	}
	if sent["reasoning_effort"] != "minimal" {
		t.Fatalf("reasoning_effort sent upstream: %v", sent)
	}
	if code, out := postChat(t, f, hiBody+`,"reasoning_effort":"low"}`); !served(code, out) {
		t.Fatalf("reasoning_effort low: status %d body %v", code, out)
	}
}

// prompt_cache_key is the request's chat@3 conversation label.
func TestPromptCacheKeyIsTheConversation(t *testing.T) {
	f := fieldsWindow(t)
	if code, out := postChat(t, f, hiBody+`,"prompt_cache_key":"session-7"}`); !served(code, out) {
		t.Fatalf("status %d body %v", code, out)
	}
}
