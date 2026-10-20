package inference

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestStoredBodyGoesCounted sends a chat with a stored list and a stored
// text past one frame to an upstream that answers 411 to a chunked body. The
// runtime states the body's length on its one send, and the chat completes
// with the stored text upstream.
func TestStoredBodyGoesCounted(t *testing.T) {
	const model = "anthropic/claude-sonnet-5"
	said := "stored words " + strings.Repeat("é", 600000)
	var mu sync.Mutex
	var lengths []int64
	var posted string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		lengths = append(lengths, r.ContentLength)
		mu.Unlock()
		if r.ContentLength < 0 {
			http.Error(w, "length required", http.StatusLengthRequired)
			return
		}
		if int64(len(body)) != r.ContentLength {
			t.Errorf("read %d bytes of a stated %d", len(body), r.ContentLength)
		}
		mu.Lock()
		posted = string(body)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	host := router.OpenAICompatible("fixture-length", up.URL, "/api/v1", []string{model})
	routes := router.New(host)
	routes.Survey()
	store := &expiringTextStore{}
	listed := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Digest: store.put([]byte(said))}}}
	list := store.put([]byte("[" + string(wire.EncodeChatMessageAt(&listed, 1)) + "]"))
	p, err := New(Config{Router: routes, LocalHTTP: fixtureEngineHTTP(nil), ChatLogicalOwner: "fixture-chat", StoredText: store.open,
		Admit: func(context.Context, *router.Host, string) (string, bool) { return "", true },
		Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
			return nil, "unavailable"
		},
		Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	request := chatversion.Up(chat3RequestFixture())
	request.Target.Model = model
	request.Identity.HistoryEpoch = p.GetChatHistoryWindow(caller).Window.HistoryEpoch
	request.Content.MessageLists = []string{list}
	ctx := WithRoute(t.Context(), RouteWindow, "fixture")
	a := p.StartV4(ctx, caller, request)
	if a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("admission: %+v", a)
	}
	select {
	case <-p.visible(caller, a.Request).finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(lengths) != 1 || lengths[0] <= 0 || !strings.Contains(posted, said) {
		t.Fatalf("lengths %v, stored text upstream %v", lengths, strings.Contains(posted, said))
	}
}
