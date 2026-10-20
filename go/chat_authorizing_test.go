package inference

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	rights "github.com/openabstractions/abstraction-rights/go/abstraction/rights/api"
	router "github.com/openabstractions/abstraction-router/go"
)

type authorizingTestCaller struct {
	context.Context
	peer *atomic.Pointer[identity.Peer]
}

func (c authorizingTestCaller) ChatOperationCaller() func() *identity.Peer {
	return c.peer.Load
}

type fencedAuthorizingTestCaller struct {
	context.Context
	caller chatOperationCaller
}

func (c fencedAuthorizingTestCaller) ChatOperationCaller() (func() *identity.Peer, func(*identity.Peer, func()) bool) {
	return c.caller.read, c.caller.commit
}

type authorizingTestChange <-chan struct{}

func (authorizingTestChange) Error() string { return "rights:unavailable" }

func (s authorizingTestChange) AwaitRightsChange(ctx context.Context, _ bool, callerChanged <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-s:
		return ctx.Err() == nil
	case <-callerChanged:
		return ctx.Err() == nil
	}
}

type lateAuthorizingTestChange struct {
	authorizingTestChange
	entered chan struct{}
}

func (s lateAuthorizingTestChange) AwaitRightsChange(ctx context.Context, first bool, callerChanged <-chan struct{}) bool {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	return s.authorizingTestChange.AwaitRightsChange(ctx, first, callerChanged)
}

func TestChat3AuthorizingOwnsOneOperationBeforeDispatch(t *testing.T) {
	for _, test := range []struct {
		name, after, contentCause string
		want                      wire.ChatResultOutcome
		posts                     int
	}{
		{"permit", "permitted", "", wire.ChatResultOutcomeCompleted, 1},
		{"block", "denied", "", wire.ChatResultOutcomeFailed, 0},
		{"cancel", "permitted", "", wire.ChatResultOutcomeCancelled, 0},
		{"owner-lost", "permitted", "", wire.ChatResultOutcomeFailed, 0},
		{"final-recover", "permitted", "", wire.ChatResultOutcomeCompleted, 1},
		{"final-cancel", "permitted", "", wire.ChatResultOutcomeCancelled, 0},
		{"final-image-revoked", "permitted", "content:read:forbidden", wire.ChatResultOutcomeFailed, 0},
		{"final-image-changed", "permitted", "content:digest", wire.ChatResultOutcomeFailed, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			const model = "anthropic/claude-sonnet-5"
			var posts atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/v1/chat/completions" {
					http.NotFound(w, r)
					return
				}
				posts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(up.Close)
			host := router.OpenAICompatible("fixture-authorizing", up.URL, "/api/v1", []string{model})
			host.BindingID = "held-registration"
			host.ReportCapabilities(func(context.Context, []string) map[string]*router.ModelCapabilities {
				return map[string]*router.ModelCapabilities{model: {Input: []string{"text", "image"}}}
			})
			routes := router.New(host)
			routes.Survey()
			changed := make(chan struct{})
			var available atomic.Bool
			var current atomic.Pointer[identity.Peer]
			var decisions, admits, standingReads atomic.Int32
			finalChanged := make(chan struct{})
			finalWaiting := make(chan struct{}, 1)
			cfg := Config{Router: routes, LocalHTTP: fixtureEngineHTTP(nil), ChatLogicalOwner: "fixture-chat", MaxOperations: 1,
				Admit: func(context.Context, *router.Host, string) (string, bool) {
					admits.Add(1)
					return "", true
				},
				Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
					t.Error("local waiting chat read a credential")
					return nil, "unavailable"
				},
				Decide: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
					if available.Load() {
						decisions.Add(1)
						if peer := PeerFromContext(ctx); peer == nil || peer != current.Load() {
							t.Error("Rights or standing read used the original proof")
						}
						return test.after, nil
					}
					if _, ok := ctx.(chatRightsDecisionContext); ok {
						return "unavailable", authorizingTestChange(changed)
					}
					return "unavailable", nil
				}}
			late := strings.HasPrefix(test.name, "final-")
			if late {
				cfg.Standing = func(ctx context.Context, _ Subject, _, _ string) (string, error) {
					if peer := PeerFromContext(ctx); peer == nil || peer != current.Load() {
						t.Error("final standing used the original proof")
					}
					if _, marked := ctx.(chatRightsDecisionContext); marked && standingReads.Add(1) == 2 {
						return "", lateAuthorizingTestChange{authorizingTestChange(finalChanged), finalWaiting}
					}
					return "", nil
				}
			}
			var contentChanged atomic.Bool
			var contentReads atomic.Int32
			digest := digestOf(pngOne)
			if test.contentCause != "" {
				cfg.ResolveContent = func(ctx context.Context, subject Subject, requested string, _ int64) ([]byte, ContentOutcome) {
					contentReads.Add(1)
					if PeerFromContext(ctx) != current.Load() || subject != caller || requested != digest {
						t.Error("content read changed caller proof or immutable image digest")
					}
					if !contentChanged.Load() {
						return pngOne, ContentResolved
					}
					if test.name == "final-image-revoked" {
						return nil, ContentForbidden
					}
					return pngTwo, ContentResolved
				}
			}
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			request := chat3RequestFixture()
			request.Target.Model = model
			request.Identity.HistoryEpoch = p.GetChatHistoryWindow(caller).Window.HistoryEpoch
			if test.contentCause != "" {
				request.Content.Messages[0].Parts = append(request.Content.Messages[0].Parts, wire.ChatInputPart{
					Kind: wire.PartKindImage, Digest: digest, MediaType: "image/png",
				})
			}
			peer := &identity.Peer{}
			current.Store(peer)
			ctx := authorizingTestCaller{WithPeer(WithRoute(t.Context(), RouteWindow, "fixture"), peer), &current}
			a := p.StartV3(ctx, caller, request)
			if a.Outcome != wire.ChatStartOutcomeAccepted || a.Request == "" {
				t.Fatalf("admission: %+v", a)
			}
			if again := p.StartV3(ctx, caller, request); again.Request != a.Request || again.Outcome != a.Outcome {
				t.Fatalf("same-key admission: %+v", again)
			}
			page := p.ObserveV3(ctx, caller, a.Request, 0, 256, 65536, 0)
			if page.AtEnd || len(page.Events) != 1 || page.Events[0].Progress == nil || page.Events[0].Progress.Phase != wire.ChatProgressPhaseAuthorizing {
				t.Fatalf("first page: %+v", page)
			}
			op := p.visible(caller, a.Request)
			// Probe beyond the ordinary idle horizon while the Rights wait owns the chat.
			const authorizingIdleProbe = 24 * time.Hour
			if op == nil || op.stopIdle(time.Now().Add(authorizingIdleProbe), time.Second) || p.active(caller) != 0 || posts.Load() != 0 {
				t.Fatal("waiting chat used dispatch capacity, went idle, or sent upstream")
			}
			if test.name == "cancel" {
				c := p.CancelV3(ctx, caller, a.Request)
				if c.Outcome != wire.CancelOutcomeCancelled {
					t.Fatalf("cancellation: %+v", c)
				}
			}
			if test.name == "owner-lost" {
				current.Store(nil)
			} else {
				current.Store(&identity.Peer{})
			}
			available.Store(true)
			close(changed)
			if late {
				// Allow the fixture's second standing read to publish its pending event.
				const finalRightsWaitBudget = 5 * time.Second
				ctx, cancel := context.WithTimeout(ctx, finalRightsWaitBudget)
				defer cancel()
				select {
				case <-finalWaiting:
				case <-ctx.Done():
					t.Fatal("final unavailable did not leave the operation waiting")
				}
				p.mu.Lock()
				retainedCapacity := len(p.pendingStarts) + len(p.pendingSubjects) + len(p.pendingModels)
				p.mu.Unlock()
				if retainedCapacity != 0 || p.active(caller) != 0 || posts.Load() != 0 || admits.Load() != 1 {
					t.Fatal("final Rights wait retained admission work or sent to the engine")
				}
				if again := p.StartV3(ctx, caller, request); again.Request != a.Request || again.Outcome != a.Outcome {
					t.Fatalf("waiting final admission changed the handle: %+v", again)
				}
				if test.name == "final-cancel" && p.CancelV3(ctx, caller, a.Request).Outcome != wire.CancelOutcomeCancelled {
					t.Fatal("waiting final admission did not cancel")
				}
				if test.contentCause != "" && contentReads.Load() != 1 {
					t.Fatal("expected the first image read before the final Rights wait")
				}
				contentChanged.Store(true)
				close(finalChanged)
			}
			var end *wire.ChatResult
			for cursor, tries := page.Next, 0; tries < 10 && end == nil; tries++ {
				page = p.ObserveV3(ctx, caller, a.Request, cursor, 256, 65536, 1000)
				for _, event := range page.Events {
					if event.Progress != nil && event.Progress.Phase == wire.ChatProgressPhaseAuthorizing {
						t.Fatal("authorizing progress repeated")
					}
					if event.End != nil {
						end = event.End
					}
				}
				cursor = page.Next
			}
			if end == nil || end.Outcome != test.want || posts.Load() != int32(test.posts) {
				t.Fatalf("end %+v with %d engine sends", end, posts.Load())
			}
			if test.name == "block" && (end.Refusal == nil || end.Refusal.Source != rights.RefusalSourceRights || end.Refusal.Decision != rights.RefusalDecisionDenied || end.ServedBy != nil) {
				t.Fatalf("block lacked its typed refusal: %+v", end)
			}
			if test.name == "owner-lost" && (end.Cause != "binding:unavailable" || decisions.Load() != 0) {
				t.Fatalf("lost owner reached an authority decision: %+v", end)
			}
			if late && admits.Load() != 1 {
				t.Fatalf("final Rights recovery replayed provider admission: %d calls", admits.Load())
			}
			if test.contentCause != "" && (end.Cause != test.contentCause || contentReads.Load() != 2) {
				t.Fatalf("expected a fresh image refusal, got %+v after %d reads", end, contentReads.Load())
			}
		})
	}
}

func TestAuthorizingWindowCommitsOnlyCurrentCaller(t *testing.T) {
	for _, stale := range []string{"permit", "rights-refusal", "input-refusal"} {
		t.Run(stale, func(t *testing.T) {
			const model = "anthropic/claude-sonnet-5"
			const fixtureBudget = 4 * time.Second
			ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
			defer cancel()
			original, renewed := &identity.Peer{}, &identity.Peer{}
			var current atomic.Pointer[identity.Peer]
			current.Store(original)
			var posts, admits, commits, asks, contentReads atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				posts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(up.Close)
			host := router.OpenAICompatible("fixture-window", up.URL, "/api/v1", []string{model})
			host.BindingID = "fixture-window-binding"
			host.ReportCapabilities(func(context.Context, []string) map[string]*router.ModelCapabilities {
				return map[string]*router.ModelCapabilities{model: {Input: []string{"text", "image"}}}
			})
			routes := router.New(host)
			routes.Survey()
			available := make(chan struct{})
			p, err := New(Config{
				Router: routes, LocalHTTP: fixtureEngineHTTP(nil), ChatLogicalOwner: "fixture-window", MaxOperations: 1,
				Admit: func(context.Context, *router.Host, string) (string, bool) {
					admits.Add(1)
					return "", true
				},
				Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
					t.Error("local waiting chat read a credential")
					return nil, "unavailable"
				},
				Decide: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
					select {
					case <-available:
						peer := PeerFromContext(ctx)
						if stale == "rights-refusal" && peer == original {
							return "denied", nil
						}
						return "permitted", nil
					default:
						return "unavailable", authorizingTestChange(available)
					}
				},
				Standing: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
					if _, preparing := ctx.(chatRightsDecisionContext); preparing && stale == "permit" && PeerFromContext(ctx) == renewed {
						return "rights:denied", nil
					}
					return "", nil
				},
				ResolveContent: func(ctx context.Context, _ Subject, _ string, _ int64) ([]byte, ContentOutcome) {
					contentReads.Add(1)
					if PeerFromContext(ctx) == original {
						return nil, ContentForbidden
					}
					return pngOne, ContentResolved
				},
				AskInput: func(context.Context, Subject, string) { asks.Add(1) },
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			request := chat3RequestFixture()
			request.Target.Model = model
			request.Identity.HistoryEpoch = p.GetChatHistoryWindow(caller).Window.HistoryEpoch
			if stale == "input-refusal" {
				request.Content.Messages[0].Parts = append(request.Content.Messages[0].Parts, wire.ChatInputPart{
					Kind: wire.PartKindImage, Digest: digestOf(pngOne), MediaType: "image/png",
				})
			}
			start := fencedAuthorizingTestCaller{WithPeer(WithRoute(ctx, RouteWindow, "fixture"), original), chatOperationCaller{
				read: current.Load,
				commit: func(peer *identity.Peer, record func()) bool {
					if commits.Add(1) == 1 {
						// Replace the caller after the final read, before the
						// Window's short settlement can take effect.
						current.Store(renewed)
					}
					if peer != current.Load() {
						return false
					}
					record()
					return true
				},
			}}
			a := p.StartV3(start, caller, request)
			if a.Outcome != wire.ChatStartOutcomeAccepted || a.Request == "" {
				t.Fatalf("admission: %+v", a)
			}
			close(available)
			for cursor := int64(0); ctx.Err() == nil; {
				page := p.ObserveV3(ctx, caller, a.Request, cursor, 256, 65536, 1000)
				for _, event := range page.Events {
					if event.End == nil {
						continue
					}
					if stale == "permit" {
						if event.End.Outcome != wire.ChatResultOutcomeFailed || event.End.Cause != "rights:denied" || posts.Load() != 0 {
							t.Fatalf("stale Permit dispatched: %+v, sends=%d", event.End, posts.Load())
						}
					} else if event.End.Outcome != wire.ChatResultOutcomeCompleted || posts.Load() != 1 {
						t.Fatalf("superseded refusal settled: %+v, sends=%d", event.End, posts.Load())
					}
					if commits.Load() != 2 || admits.Load() != 1 || asks.Load() != 0 || stale == "input-refusal" && contentReads.Load() != 2 {
						t.Fatalf("commits=%d admits=%d asks=%d content=%d", commits.Load(), admits.Load(), asks.Load(), contentReads.Load())
					}
					return
				}
				cursor = page.Next
			}
			t.Fatal("the current caller did not settle the accepted operation")
		})
	}
}
