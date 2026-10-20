package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

type chatCacheBodies struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (b *chatCacheBodies) add(body []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bodies = append(b.bodies, body)
}

func (b *chatCacheBodies) last() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.bodies[len(b.bodies)-1]
}

// Discovery uses loopback. Completion uses an in-memory transport.
func TestHostedLegacyGrowingToolHistory(t *testing.T) {
	recorded := &chatCacheBodies{}
	client := &http.Client{Transport: imageRoundTrip(func(r *http.Request) (*http.Response, error) {
		data := `{"data":[{"id":"deepseek-flash"}]}`
		if r.Method == http.MethodPost {
			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil {
				return nil, err
			}
			recorded.add(body)
			var payload struct{ Messages []json.RawMessage }
			if err := json.Unmarshal(body, &payload); err != nil {
				return nil, err
			}
			n := len(payload.Messages) / 2
			data = fmt.Sprintf(`data: {"choices":[{"delta":{"reasoning_content":"trace-%d","tool_calls":[{"index":0,"id":"call_%d","function":{"name":"read","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":100,"completion_tokens":3,"prompt_cache_hit_tokens":%d}}

data: [DONE]

`, n, n, n)
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(data)), Request: r}, nil
	})}
	listing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected request %s", r.Method)
		}
		fmt.Fprint(w, `{"data":[{"id":"deepseek-flash"}]}`)
	}))
	t.Cleanup(listing.Close)
	host := router.NewHosted("deepseek", listing.URL, router.WireOpenAICompatible, "deepseek")
	routes := router.New(host)
	routes.UseCredentials(func(context.Context, string, string, string) (map[string]string, error) { return nil, nil })
	routes.Survey()
	f := setup(t, router.WireOpenAICompatible, func(c *Config) {
		c.Router = routes
		c.HTTP = client
		c.Apply = func(context.Context, Subject, string, string, string) (map[string]string, string) {
			return nil, "applied"
		}
		c.Decide = func(context.Context, Subject, string, string) (string, error) { return "permitted", nil }
	})
	req := wire.Request{Model: "deepseek-flash", Guarantees: []wire.RequestGuarantee{wire.RequestGuaranteeHostedAllowed},
		Messages: []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{{Kind: wire.PartKindText, Text: "Make a long change."}}}},
		Tools:    []wire.Tool{{Name: "read", Parameters: `{"type":"object"}`}}}
	ctx := WithDeclaredCredential(WithExecutionPlacement(t.Context(), ExecutionRemote))
	var fields, prior []byte
	for i := 0; i < 12; i++ {
		admission := f.provider.Start(ctx, caller, req)
		if admission.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("step %d: %+v", i, admission)
		}
		_, reply, _ := drain(t, f.provider, caller, admission.Operation)
		if reply.Outcome != wire.ReplyOutcomeCompleted {
			t.Fatal(reply)
		}
		rec := f.waitLogged(t, i+1)[i]
		if rec.ChatVersion == 3 || rec.Selection != "explicit_model" {
			t.Fatal(rec)
		}
		if rec.ChatUsage == nil || rec.ChatUsage.CacheRead == nil || *rec.ChatUsage.CacheRead != int64(i) || reply.Usage.Cached != int64(i) {
			t.Fatalf("step %d cache usage: %+v %+v", i, rec.ChatUsage, reply.Usage)
		}
		raw := recorded.last()
		before, _, ok := bytes.Cut(raw, []byte(`"messages":`))
		var body struct {
			Messages json.RawMessage
		}
		if !ok || json.Unmarshal(raw, &body) != nil || len(body.Messages) < 2 {
			t.Fatal("missing messages")
		}
		if i > 0 && (!bytes.Equal(fields, before) || !bytes.HasPrefix(body.Messages, prior)) {
			t.Fatalf("prefix changed at %d", i)
		}
		var messages []json.RawMessage
		if json.Unmarshal(body.Messages, &messages) != nil || len(messages) != 2*i+1 {
			t.Fatal(i, len(messages))
		}
		for k := 0; k < i; k++ {
			if !bytes.Contains(messages[2*k+1], []byte(fmt.Sprintf(`"reasoning_content":"trace-%d"`, k))) || !bytes.Contains(messages[2*k+2], []byte(fmt.Sprintf(`"content":"result-%d"`, k))) {
				t.Fatalf("missing turn %d at %d", k, i)
			}
		}
		fields, prior = before, body.Messages[:len(body.Messages)-1]
		id := fmt.Sprintf("call_%d", i)
		req.Messages = append(req.Messages, wire.Message{Role: wire.RoleAssistant, Parts: []wire.Part{{Kind: wire.PartKindToolCall, CallID: id, Name: "read", Arguments: "{}"}}}, wire.Message{Role: wire.RoleTool, Parts: []wire.Part{{Kind: wire.PartKindToolResult, CallID: id, Text: fmt.Sprintf("result-%d", i)}}})
	}
}
