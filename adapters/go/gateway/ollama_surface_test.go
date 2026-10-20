package gateway

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// pageAssist is a Chromium extension origin in the exact form the person adds.
const pageAssist = "chrome-extension://jfgfiigpkhlkbnfnbobbkinehhfdhndo"

// addedOrigins is the person's list of extension origins as the runtime holds
// it, changed while the window serves.
type addedOrigins struct {
	mu   sync.Mutex
	list []string
}

func (a *addedOrigins) set(origins ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.list = origins
}

func (a *addedOrigins) read() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.list...)
}

// rootRequest sends method / to the window with the given extra headers.
func rootRequest(t *testing.T, f *fixture, method string, headers map[string]string) (int, string, string) {
	t.Helper()
	req, err := http.NewRequest(method, f.base+"/", nil)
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
	return resp.StatusCode, resp.Header.Get("Content-Type"), string(raw)
}

// HEAD / and GET / answer "Ollama is running" as Ollama does, on the window
// and on the standard-port window, under the same Host and Origin guards as
// every route (ruling 2026-11-24 item 39, 4). The answer carries no data and
// reaches no model server.
func TestTheRootAnswersOllamaIsRunningUnderTheGuards(t *testing.T) {
	subject := inference.Subject{Account: account(t), Program: "/apps/ollama-probe"}
	bind := func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil }
	origins := &addedOrigins{}
	origins.set(pageAssist)
	for name, f := range map[string]*fixture{
		"window":        setupWith(t, fixtureOptions{bind: bind, origins: origins.read}),
		"standard port": setupWith(t, fixtureOptions{bind: bind, origins: origins.read, apiOnly: true}),
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			code, kind, body := rootRequest(t, f, method, nil)
			want := "Ollama is running"
			if method == http.MethodHead {
				want = ""
			}
			if code != http.StatusOK || !strings.HasPrefix(kind, "text/plain") || body != want {
				t.Errorf("%s %s /: %d %q %q", name, method, code, kind, body)
			}
		}
		if code, _, body := rootRequest(t, f, http.MethodGet, map[string]string{"Origin": pageAssist}); code != http.StatusOK || body != "Ollama is running" {
			t.Errorf("%s: an added extension's probe: %d %q", name, code, body)
		}
		for guard, headers := range map[string]map[string]string{
			"web origin":   {"Origin": "https://attacker.example"},
			"rebound name": {"Host": "attacker.example:11434"},
		} {
			if code, _, body := rootRequest(t, f, http.MethodGet, headers); code != http.StatusForbidden || strings.Contains(body, "Ollama is running") {
				t.Errorf("%s, %s: %d %q", name, guard, code, body)
			}
		}
		if code, _, _ := rootRequest(t, f, http.MethodPost, nil); code == http.StatusOK {
			t.Errorf("%s: POST / answered", name)
		}
		if f.up.chats.Load() != 0 {
			t.Fatalf("%s: the root reached the model server", name)
		}
	}
}

// A browser extension's request carries its extension origin. The /api
// routes refuse it until the person adds that exact origin, and then answer
// it as the bound browser program, with the origin on the call, which the
// runtime's first-use question names. A web origin is refused even when it
// sits in the list, an origin that differs in any character is refused, and
// the /v1 routes refuse every origin (ruling 2026-11-24 item 39, 3).
func TestAnExtensionOriginIsAnsweredOnlyOnceThePersonAddsIt(t *testing.T) {
	browser := inference.Subject{Account: account(t), Program: "/apps/chrome"}
	origins := &addedOrigins{}
	f := setupWith(t, fixtureOptions{bind: func(net.Conn, time.Time) (Bound, error) { return fixedBound{browser}, nil }, origins: origins.read})
	f.grant("oalk-browser", browser.Program, true)
	chat := `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}],"stream":false}`
	refused := func(name, path string, headers map[string]string) {
		t.Helper()
		code, body := ollamaPost(t, f, path, chat, headers)
		if code != http.StatusForbidden || !strings.Contains(body, "the window does not answer web pages") {
			t.Errorf("%s: %d %s", name, code, body)
		}
	}
	refused("an extension not yet added", "/api/chat", map[string]string{"Origin": pageAssist})
	if f.up.chats.Load() != 0 {
		t.Fatal("a refused extension reached the model server")
	}
	origins.set(pageAssist, "https://attacker.example", "chrome-extension://*")
	code, body := ollamaPost(t, f, "/api/chat", chat, map[string]string{"Origin": pageAssist})
	if code != http.StatusOK || !strings.Contains(body, `"content":"Hello from the window"`) {
		t.Fatalf("an added extension: %d %s", code, body)
	}
	f.mu.Lock()
	extensions := append([]inference.BrowserExtension(nil), f.extensions...)
	f.mu.Unlock()
	if len(extensions) == 0 || extensions[len(extensions)-1] != (inference.BrowserExtension{Origin: pageAssist}) {
		t.Fatalf("the rights decision carried %+v, want the extension's origin", extensions)
	}
	for name, headers := range map[string]map[string]string{
		"a web origin in the list":        {"Origin": "https://attacker.example"},
		"a wildcard in the list":          {"Origin": "chrome-extension://*"},
		"the origin with a path":          {"Origin": pageAssist + "/"},
		"the origin in upper case":        {"Origin": strings.ToUpper(pageAssist)},
		"another extension":               {"Origin": "chrome-extension://abcdefghijklmnopabcdefghijklmnop"},
		"the extension on a foreign host": {"Origin": pageAssist, "Host": "attacker.example:11434"},
	} {
		code, body := ollamaPost(t, f, "/api/chat", chat, headers)
		if code != http.StatusForbidden {
			t.Errorf("%s: %d %s", name, code, body)
		}
	}
	refused("the extension on a /v1 route with a key", "/v1/chat/completions", map[string]string{"Origin": pageAssist, "Authorization": "Bearer oalk-browser"})
	// Two Origin headers are refused, whatever they name.
	head := "POST /api/chat HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: " + pageAssist + "\r\nOrigin: https://attacker.example\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\r\n"
	if status, body := rawRequest(t, f.window.Addr().String(), head); status != http.StatusForbidden {
		t.Errorf("two origins: %d %s", status, body)
	}
	origins.set()
	refused("an extension the person removed", "/api/chat", map[string]string{"Origin": pageAssist})
	if got := f.up.chats.Load(); got != 1 {
		t.Fatalf("the model server answered %d chats, want the added extension's one", got)
	}
}

// The extension origin grammar: exactly chrome-extension://<32 letters a to
// p> or moz-extension://<lowercase UUID>.
func TestExtensionOriginsAreExact(t *testing.T) {
	for origin, want := range map[string]bool{
		pageAssist: true,
		"moz-extension://0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0": true,
		"chrome-extension://jfgfiigpkhlkbnfnbobbkinehhfdhndq":  false,
		"chrome-extension://jfgfiigpkhlkbnfnbobbkinehhfdhnd":   false,
		pageAssist + "/":   false,
		pageAssist + ":80": false,
		"moz-extension://0F1E2D3C-4B5A-6978-8796-A5B4C3D2E1F0": false,
		"moz-extension://*":   false,
		"https://example.com": false,
		"http://127.0.0.1":    false,
		"null":                false,
		"":                    false,
	} {
		if got := IsExtensionOrigin(origin); got != want {
			t.Errorf("IsExtensionOrigin(%q) = %v, want %v", origin, got, want)
		}
	}
}

// The standard-port window answers Ollama's API alone: its /v1 routes answer
// 404 in Ollama's shape, and its /api routes serve as the window's do.
func TestTheStandardPortWindowAnswersOllamasAPIOnly(t *testing.T) {
	subject := inference.Subject{Account: account(t), Program: "/apps/ollama-client"}
	f := setupWith(t, fixtureOptions{bind: func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil }, apiOnly: true})
	f.grant("oalk-client", subject.Program, true)
	code, body := ollamaPost(t, f, "/v1/chat/completions", `{"model":"`+model+`","messages":[{"role":"user","content":"hi"}]}`, map[string]string{"Authorization": "Bearer oalk-client"})
	var out struct {
		Error string `json:"error"`
	}
	if code != http.StatusNotFound || json.Unmarshal([]byte(body), &out) != nil || !strings.Contains(out.Error, "Ollama's API only") {
		t.Fatalf("/v1 on the standard port: %d %s", code, body)
	}
	resp, err := http.Get(f.base + "/api/tags")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), model) {
		t.Fatalf("/api/tags on the standard port: %d %s", resp.StatusCode, raw)
	}
}

// think: true thinks at the model's own depth (on), whatever the model
// declares; low, medium and high map directly; false turns reasoning off.
func TestThinkTakesTheModelsOwnDepth(t *testing.T) {
	declared := func(word string) ollamaModel {
		effort := router.ReasoningEffort(word)
		return ollamaModel{name: model, alias: &router.Alias{Name: model, Capabilities: &router.ModelCapabilities{Reasoning: &router.ReasoningSupport{DefaultEffort: &effort}}}}
	}
	undeclared := ollamaModel{name: model, alias: &router.Alias{Name: model, Capabilities: &router.ModelCapabilities{Reasoning: &router.ReasoningSupport{}}}}
	cases := []struct {
		name  string
		think string
		model ollamaModel
		want  wire.ChatReasoningLevel
	}{
		{"true, declared medium", "true", declared("medium"), wire.ChatReasoningLevelOn},
		{"true, no facts", "true", ollamaModel{name: model}, wire.ChatReasoningLevelOn},
		{"low", `"low"`, declared("medium"), wire.ChatReasoningLevelLow},
		{"medium", `"medium"`, undeclared, wire.ChatReasoningLevelMedium},
		{"high", `"high"`, declared("low"), wire.ChatReasoningLevelHigh},
		{"false", "false", declared("medium"), wire.ChatReasoningLevelNone},
	}
	for _, c := range cases {
		var content wire.ChatContentV4
		if err := ollamaContent(&content, ollamaCommon{Think: json.RawMessage(c.think)}, c.model); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if r := options(&content).Reasoning; r == nil || r.Level != c.want {
			t.Errorf("%s: reasoning %+v, want %v", c.name, r, c.want)
		}
	}
	var content wire.ChatContentV4
	if err := ollamaContent(&content, ollamaCommon{Think: json.RawMessage(`"max"`)}, undeclared); err == nil {
		t.Error(`think "max" was accepted`)
	}
}

// A body the window cannot read on an Ollama route is answered in Ollama's
// error shape, and /api/embed takes a body past one frame, as /v1/embeddings
// does: the caller's share bounds it, and the host's own limits pass through.
func TestOllamaBodyFailuresAnswerInOllamasShape(t *testing.T) {
	subject := inference.Subject{Account: account(t), Program: "/apps/ollama-client"}
	f := ollamaWindow(t, func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil })
	f.grant("unused", subject.Program, true)
	// 64 texts of 32,000 bytes, within the request bounds: a body of 2 MiB.
	texts := make([]string, 64)
	for i := range texts {
		texts[i] = strings.Repeat("a", 32000)
	}
	inputs, _ := json.Marshal(texts)
	large := `{"model":"` + model + `","input":` + string(inputs) + `}`
	cases := []struct{ name, path, body string }{
		{"chat not JSON", "/api/chat", "not json"},
		{"show not JSON", "/api/show", "[1,2]"},
		{"embed not JSON", "/api/embed", "{"},
		{"generate field of the wrong type", "/api/generate", `{"model":"` + model + `","prompt":7}`},
	}
	for _, c := range cases {
		code, body := ollamaPost(t, f, c.path, c.body, nil)
		var out map[string]any
		if err := json.Unmarshal([]byte(body), &out); err != nil || code != http.StatusBadRequest || len(out) != 1 || out["error"] == nil {
			t.Errorf("%s: %d %s", c.name, code, body)
		}
	}
	if code, body := ollamaPost(t, f, "/api/embed", `{"model":"`+model+`","input":["a","b"]}`, nil); code != http.StatusOK || !strings.Contains(body, `"embeddings"`) {
		t.Fatalf("an embed within one frame: %d %s", code, body)
	}
	if code, body := ollamaPost(t, f, "/api/embed", large, nil); code != http.StatusOK || !strings.Contains(body, `"embeddings"`) {
		t.Fatalf("an embed of %d bytes: %d %.200s", len(large), code, body)
	}
}
