package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/openabstractions/abstraction-identity/listen"
)

func postSized(t *testing.T, f *fixture, path string, body io.Reader) (int, http.Header, map[string]any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, f.base+path, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer oalk-fields")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, out
}

// TestAWindowChatOfAnySize sends 4 MiB in 2,000 messages through the window,
// with and without a stated length, and reads a 4 MiB answer. Over the
// caller's share the window answers 503 with Retry-After, and over its own cap
// 400 context_length_exceeded; neither reaches the model server.
func TestAWindowChatOfAnySize(t *testing.T) {
	f := visionWindow(t, nil, nil)
	const share = 128 << 20
	table := f.window.cfg.Requests
	var messages []map[string]any
	for range 2000 {
		messages = append(messages, map[string]any{"role": "user", "content": "answer at length " + strings.Repeat("é", 1040)})
	}
	body, _ := json.Marshal(map[string]any{"model": model, "messages": messages})
	for _, from := range []io.Reader{bytes.NewReader(body), io.MultiReader(bytes.NewReader(body))} {
		code, _, out := postSized(t, f, "/v1/chat/completions", from)
		if code != http.StatusOK {
			t.Fatalf("status %d: %.300v", code, out)
		}
		text := out["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)["content"].(string)
		if len(text) != 4<<20 || strings.Trim(text, "x") != "" {
			t.Fatalf("the answer came back as %d bytes", len(text))
		}
		sent := sentUpstream(t, f)["messages"].([]any)
		if len(sent) != len(messages) {
			t.Fatalf("%d of %d messages arrived", len(sent), len(messages))
		}
		for i, m := range sent {
			if m.(map[string]any)["content"] != messages[i]["content"] {
				t.Fatalf("message %d changed", i)
			}
		}
		// The answer's last byte leaves before the handler returns; the next
		// call on the window's one table waits for it.
		for {
			release, err := table.Take(listen.RequestCaller{}, share)
			if err == nil {
				release()
				break
			}
			if t.Context().Err() != nil {
				t.Fatal("the body is still counted")
			}
		}
	}
	chats := f.up.chats.Load()
	release, err := table.Take(listen.RequestCaller{}, share)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/chat/completions", "/v1/messages", "/api/chat"} {
		code, header, out := postSized(t, f, path, bytes.NewReader(body))
		if code != http.StatusServiceUnavailable || header.Get("Retry-After") == "" {
			t.Errorf("%s over the share: %d %v %v", path, code, header, out)
		}
	}
	release()
	over := append([]byte(`{"model":"`), bytes.Repeat([]byte("x"), maxChatBodyBytes)...)
	for _, from := range []io.Reader{bytes.NewReader(over), io.MultiReader(bytes.NewReader(over))} {
		code, _, out := postSized(t, f, "/v1/chat/completions", from)
		if problem, _ := out["error"].(map[string]any); code != http.StatusBadRequest || problem["code"] != "context_length_exceeded" {
			t.Errorf("over the cap: %d %v", code, out)
		}
	}
	if f.up.chats.Load() != chats {
		t.Error("a refused body reached the model server")
	}
	if code, _, out := postSized(t, f, "/v1/chat/completions", bytes.NewReader(body)); code != http.StatusOK {
		t.Fatalf("after release: %d %v", code, out)
	}
}
