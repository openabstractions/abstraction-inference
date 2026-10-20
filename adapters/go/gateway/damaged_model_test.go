package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// A call that read a damaged model part ends, in the OpenAI, Anthropic and
// Ollama windows, with the one sentence for it and status 502.
func TestDamagedModelCallEndsWithItsSentence(t *testing.T) {
	end := wire.ChatResult{Outcome: wire.ChatResultOutcomeFailed, Cause: inference.DamagedPartWord}
	want := inference.DamagedModelSentence("")
	for _, path := range []string{"/v1/chat/completions", "/v1/messages"} {
		for _, stream := range []bool{false, true} {
			code, env := chatError(t, end, path, stream)
			if env.Error.Message != want || !stream && code != http.StatusBadGateway {
				t.Errorf("%s stream=%v: status %d, message %q", path, stream, code, env.Error.Message)
			}
		}
	}
	w := &Window{cfg: Config{Chat: &endingChat{end: end}}}
	rw := httptest.NewRecorder()
	b := fixedBound{inference.Subject{Account: "account", Program: "/apps/opencode"}}
	w.ollamaChat(rw, httptest.NewRequest(http.MethodPost, "/api/chat", strings.NewReader(`{"model":"`+model+`","messages":[{"role":"user","content":"hi"}],"stream":false}`)), b, Grant{})
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rw.Body.Bytes(), &body); err != nil || body.Error != want || rw.Code != http.StatusBadGateway {
		t.Fatalf("ollama: status %d, body %q (%v)", rw.Code, rw.Body.String(), err)
	}
}
