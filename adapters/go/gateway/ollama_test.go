package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
	router "github.com/openabstractions/abstraction-router/go"
)

// ollamaWindow is the window over the real provider and router and the fake
// Ollama host, which declares vision and tools for model, reports it loaded
// and answers embeddings.
func ollamaWindow(t *testing.T, bind Binder) *fixture {
	t.Helper()
	tools := true
	expires := time.Now().Add(4 * time.Minute).UTC().Format(time.RFC3339Nano)
	f := setupWith(t, fixtureOptions{bind: bind,
		caps: &router.ModelCapabilities{Input: []string{"text", "image"}, Output: []string{"text"}, Tools: &tools},
		ps:   `{"models":[{"name":"` + model + `","model":"` + model + `","size":2048,"expires_at":"` + expires + `"}]}`})
	f.up.server.Config.Handler.(*http.ServeMux).HandleFunc("/v1/embeddings", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"data":[{"index":0,"embedding":[0.5,-1]},{"index":1,"embedding":[2,0.25]}],"usage":{"prompt_tokens":3}}`))
	})
	return f
}

// An Ollama client's own requests, with no key, list, describe and chat with
// the model through the window: a streamed chat as newline-delimited JSON, a
// tool round whose assistant turn comes back without call ids, generate,
// embed, the version, and a pull answered with where OA adds models
// (GATEWAY-OLLAMA-SURFACE). The window binds the client by its socket.
func TestAnOllamaClientWorksAgainstTheWindow(t *testing.T) {
	if !gatewayTransportProvesProgram(t) {
		t.Skip("Program proof unavailable on current loopback transport")
	}
	f := ollamaWindow(t, realBinding(t))
	_, _, program := python(t)
	f.grant("unused", program, true)
	result, code := runScript(t, "ollama_style.py", f.base, model)
	if code != 0 {
		t.Fatalf("ollama-style client: exit %d %v", code, result)
	}
	checks := map[string]string{
		"version":           ollamaAPIVersion,
		"tags":              "[" + model + "]",
		"capabilities":      "[completion vision tools]",
		"ps":                "[" + model + "]",
		"chat_content_type": "application/x-ndjson",
		"chat_text":         "Hello from the window",
		"chat_done":         "map[done:true done_reason:stop eval_count:4 model:" + model + " prompt_eval_count:5]",
		"tool_calls":        "[map[arguments:map[path:a.py] name:replace_lines]]",
		"after_tool":        "Edited",
		"generate":          "map[done:true done_reason:stop response:Hello from the window]",
		"load":              "load",
		"embeddings":        "[[0.5 -1] [2 0.25]]",
		"pull":              "map[error:Add models in OpenAbstractions' Catalog status:400]",
	}
	for key, want := range checks {
		if got := fmt.Sprint(result[key]); got != want {
			t.Errorf("%s: got %s, want %s", key, got, want)
		}
	}
	for _, rec := range f.logged() {
		if rec.Outcome == "completed" && (!samePath(rec.Program, program) || rec.Route != inference.RouteWindow) {
			t.Fatalf("audit record %+v", rec)
		}
	}
}

// ollamaPost sends body to an Ollama route with the given extra headers and
// no key.
func ollamaPost(t *testing.T, f *fixture, path, body string, headers map[string]string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, f.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		if k == "Host" {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

// The Ollama routes keep ruling F's guards: a request a browser page sends
// carries an Origin and is refused, as is one addressed to another host
// name; the /v1 routes still require a key; and a field the window cannot
// honour is refused 400 naming it, in Ollama's error shape, before anything
// reaches the model server.
func TestTheOllamaRoutesKeepTheWindowGuards(t *testing.T) {
	subject := inference.Subject{Account: account(t), Program: "/apps/ollama-client"}
	f := ollamaWindow(t, func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil })
	f.grant("unused", subject.Program, true)
	chat := `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}],"stream":false}`
	cases := []struct {
		name, path, body string
		headers          map[string]string
		status           int
		says             string
	}{
		{"origin", "/api/chat", chat, map[string]string{"Origin": "chrome-extension://abc"}, http.StatusForbidden, "the window does not answer web pages"},
		{"host", "/api/chat", chat, map[string]string{"Host": "attacker.example:11434"}, http.StatusForbidden, "the window answers 127.0.0.1, [::1] and localhost only"},
		{"option", "/api/chat", `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}],"options":{"top_k":40,"mirostat":1}}`, nil, http.StatusBadRequest,
			"options.mirostat, options.top_k are not supported by the OpenAbstractions gateway"},
		{"field", "/api/generate", `{"model":"` + model + `","prompt":"hi","suffix":"end"}`, nil, http.StatusBadRequest, "suffix is not supported"},
		{"remote image", "/api/chat", `{"model":"` + model + `","messages":[{"role":"user","content":"hi","images":["https://example.com/a.png"]}]}`, nil, http.StatusBadRequest,
			"images with a remote URL is not supported"},
		{"push", "/api/push", `{"model":"` + model + `"}`, nil, http.StatusBadRequest, "Add models in OpenAbstractions' Catalog"},
	}
	for _, c := range cases {
		code, body := ollamaPost(t, f, c.path, c.body, c.headers)
		var out struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(body), &out); err != nil || code != c.status || !strings.HasPrefix(out.Error, c.says) {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
	}
	if f.up.chats.Load() != 0 {
		t.Fatalf("a refused request reached the model server %d times", f.up.chats.Load())
	}
	if code, body := ollamaPost(t, f, "/v1/chat/completions", chat, nil); code != http.StatusUnauthorized {
		t.Fatalf("a /v1 request without a key: %d %s", code, body)
	}
	code, body := ollamaPost(t, f, "/api/chat", chat, map[string]string{"Host": "localhost:11434"})
	if code != http.StatusOK || !strings.Contains(body, `"content":"Hello from the window"`) || !strings.Contains(body, `"done":true`) {
		t.Fatalf("a keyless chat addressed to localhost: %d %s", code, body)
	}
}

// An image an Ollama client sends as base64 in a message's images reaches
// the vision model as the same bytes, as an image_url does.
func TestAnOllamaImageReachesTheVisionModel(t *testing.T) {
	subject := inference.Subject{Account: account(t), Program: "/apps/ollama-vision"}
	content := &memContent{}
	f := setupWith(t, fixtureOptions{bind: func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil }, content: content})
	f.grant("unused", subject.Program, true)
	code, body := ollamaPost(t, f, "/api/chat", `{"model":"`+model+`","stream":false,"messages":[{"role":"user","content":"what is this?","images":["`+onePixelPNG+`"]}]}`, nil)
	if code != http.StatusOK || !strings.Contains(body, "Hello from the window") {
		t.Fatalf("%d %s", code, body)
	}
	if urls := upstreamImages(t, f); len(urls) != 1 || urls[0] != "data:image/png;base64,"+onePixelPNG {
		t.Fatalf("the model server received images %q", urls)
	}
	if len(content.stored()) != 1 {
		t.Fatalf("stored %q", content.stored())
	}
}

// Ollama's names map to the router's: a listed name is asked for as listed,
// and Ollama's implicit tag latest is dropped from one the window does not
// list.
func TestOllamaNamesMapToRouterAliases(t *testing.T) {
	models := []ollamaModel{{name: "qwen3.6-35b-a3b"}, {name: "llama3.2:3b"}, {name: "odd:latest"}}
	for name, want := range map[string]string{"qwen3.6-35b-a3b:latest": "qwen3.6-35b-a3b", "llama3.2:3b": "llama3.2:3b", "odd:latest": "odd:latest"} {
		if m, ok := ollamaFind(models, name); !ok || m.name != want {
			t.Errorf("%s found %q %v, want %q", name, m.name, ok, want)
		}
	}
	if _, ok := ollamaFind(models, "llama3.2"); ok {
		t.Error("a family name matched a listed alias")
	}
	for name, want := range map[string]string{"qwen3.6-35b-a3b": "qwen3.6-35b-a3b:latest", "llama3.2:3b": "llama3.2:3b", "hf.co/org/model": "hf.co/org/model:latest", "registry:5000/m": "registry:5000/m:latest"} {
		if got := ollamaName(name); got != want {
			t.Errorf("ollamaName(%q) = %q, want %q", name, got, want)
		}
	}
}
