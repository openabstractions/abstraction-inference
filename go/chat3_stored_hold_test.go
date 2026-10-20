package inference

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	router "github.com/openabstractions/abstraction-router/go"
)

// expiringTextStore is a stand-in for the stored text the runtime reads: it
// drops, on sweep, every object no running operation names, as the store
// drops text after its last use.
type expiringTextStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (s *expiringTextStore) put(data []byte) string {
	digest := digestOf(data)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects == nil {
		s.objects = map[string][]byte{}
	}
	s.objects[digest] = data
	return digest
}

func (s *expiringTextStore) open(_ context.Context, _ Subject, digest string) (io.ReadCloser, ContentOutcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[digest]
	if !ok {
		return nil, ContentUnknown
	}
	return io.NopCloser(bytes.NewReader(data)), ContentResolved
}

func (s *expiringTextStore) sweep(named map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for digest := range s.objects {
		if !named[digest] {
			delete(s.objects, digest)
		}
	}
}

// TestStoredTextOutlivesASlowStart holds a chat with a stored list, whose
// message names its text by digest. The store drops everything no operation
// names twice: when the check first opens the text, after the list was read,
// and in the final Rights wait after the check. The request reads its
// content again once Rights answers and completes with the stored text
// upstream.
func TestStoredTextOutlivesASlowStart(t *testing.T) {
	const model = "anthropic/claude-sonnet-5"
	said := "stored words " + strings.Repeat("é", 600000)
	var posted atomic.Value
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		posted.Store(string(body))
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(up.Close)
	host := router.OpenAICompatible("fixture-stored", up.URL, "/api/v1", []string{model})
	host.BindingID = "held-registration"
	routes := router.New(host)
	routes.Survey()

	store := &expiringTextStore{}
	part := store.put([]byte(said))
	listed := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Digest: part}}}
	list := store.put([]byte("[" + string(wire.EncodeChatMessageAt(&listed, 1)) + "]"))

	changed, finalChanged := make(chan struct{}), make(chan struct{})
	finalWaiting := make(chan struct{}, 1)
	var available atomic.Bool
	var current atomic.Pointer[identity.Peer]
	var standingReads atomic.Int32
	var p *Provider
	var err error
	var swept atomic.Bool
	open := func(ctx context.Context, subject Subject, digest string) (io.ReadCloser, ContentOutcome) {
		if digest == part && swept.CompareAndSwap(false, true) {
			store.sweep(p.NamedInputs())
		}
		return store.open(ctx, subject, digest)
	}
	p, err = New(Config{Router: routes, LocalHTTP: fixtureEngineHTTP(nil), ChatLogicalOwner: "fixture-chat", MaxOperations: 1,
		StoredText: open,
		Admit:      func(context.Context, *router.Host, string) (string, bool) { return "", true },
		Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
			return nil, "unavailable"
		},
		Decide: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
			if available.Load() {
				return "permitted", nil
			}
			if _, ok := ctx.(chatRightsDecisionContext); ok {
				return "unavailable", authorizingTestChange(changed)
			}
			return "unavailable", nil
		},
		Standing: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
			if _, marked := ctx.(chatRightsDecisionContext); marked && standingReads.Add(1) == 2 {
				return "", lateAuthorizingTestChange{authorizingTestChange(finalChanged), finalWaiting}
			}
			return "", nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	request := chatversion.Up(chat3RequestFixture())
	request.Target.Model = model
	request.Identity.HistoryEpoch = p.GetChatHistoryWindow(caller).Window.HistoryEpoch
	request.Content.MessageLists = []string{list}
	peer := &identity.Peer{}
	current.Store(peer)
	ctx := authorizingTestCaller{WithPeer(WithRoute(t.Context(), RouteWindow, "fixture"), peer), &current}
	a := p.StartV4(ctx, caller, request)
	if a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("admission: %+v", a)
	}
	if _, ok := p.RelayedInput(list, func(*router.Host) bool { return true }); ok {
		t.Fatal("a request read as relayed before its content check")
	}
	current.Store(&identity.Peer{})
	available.Store(true)
	close(changed)
	select {
	case <-finalWaiting:
	case <-p.visible(caller, a.Request).finished:
		t.Fatalf("the chat ended before its final Rights wait: %+v", p.ObserveV3(ctx, caller, a.Request, 0, 256, 65536, 0).Events)
	case <-t.Context().Done():
		t.Fatal("the chat did not reach its final Rights wait")
	}
	store.sweep(p.NamedInputs())
	if subject, ok := p.RelayedInput(part, func(h *router.Host) bool { return h.Name == "fixture-stored" }); !ok || subject != caller {
		t.Fatalf("the running request's stored text read as %+v %v for its host", subject, ok)
	}
	if _, ok := p.RelayedInput(part, func(*router.Host) bool { return false }); ok {
		t.Fatal("a stored text read as relayed to another host")
	}
	close(finalChanged)

	var end *wire.ChatResult
	for cursor, tries := int64(0), 0; tries < 10 && end == nil; tries++ {
		page := p.ObserveV3(ctx, caller, a.Request, cursor, 256, 65536, 1000)
		for _, event := range page.Events {
			if event.End != nil {
				end = event.End
			}
		}
		cursor = page.Next
	}
	if end == nil || end.Outcome != wire.ChatResultOutcomeCompleted {
		t.Fatalf("a stored text dropped during the start: %+v", end)
	}
	if body, _ := posted.Load().(string); !strings.Contains(body, said) {
		t.Fatalf("upstream lacked the stored text: %d bytes", len(body))
	}
}
