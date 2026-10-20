package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	router "github.com/openabstractions/abstraction-router/go"
)

type nativeAuthorizingChange <-chan struct{}

func (nativeAuthorizingChange) Error() string { return "rights:unavailable" }

func (c nativeAuthorizingChange) AwaitRightsChange(ctx context.Context, _ bool, callerChanged <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-callerChanged:
	case <-c:
	}
	return ctx.Err() == nil
}

func TestNativeChatAuthorizingSurvivesItsStartFrame(t *testing.T) {
	if programProofUnavailable() {
		t.Skip("requires Program proof on the native fixture endpoint")
	}
	for _, cancelWhileWaiting := range []bool{false, true} {
		name := "recover"
		if cancelWhileWaiting {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			const model = "fixture-model"
			var posts atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
					http.NotFound(w, r)
					return
				}
				posts.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(up.Close)
			host := router.OpenAICompatible("fixture-native-authorizing", up.URL, "/v1", []string{model})
			host.BindingID = "held-registration"
			routes := router.New(host)
			routes.Survey()
			var available atomic.Bool
			changed := make(chan struct{})
			p, err := inference.New(inference.Config{Router: routes, LocalHTTP: fixtureLocalEngine(t, up), ChatLogicalOwner: "fixture-chat",
				Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
					t.Error("local waiting chat read a credential")
					return nil, "unavailable"
				},
				Decide: func(ctx context.Context, subject inference.Subject, _, _ string) (string, error) {
					peer := inference.PeerFromContext(ctx)
					if peer == nil {
						t.Error("decision lacked the verified native caller")
						return "unavailable", nil
					}
					current, err := SubjectFromPeer(peer)
					if err != nil || current != subject {
						t.Error("decision lacked the verified native caller")
						return "unavailable", nil
					}
					if available.Load() {
						return "permitted", nil
					}
					if _, marked := ctx.(interface{ ObserveRightsRecovery() }); marked {
						return "unavailable", nativeAuthorizingChange(changed)
					}
					return "unavailable", nil
				}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			endpoint := endpointFor(t)
			h, err := ListenForPlacement(endpoint, p, inference.ExecutionLocal)
			if err != nil {
				t.Fatal(err)
			}
			h.ApplicationChatV3 = true
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- h.Serve(ctx) }()
			t.Cleanup(func() { cancel(); <-done })
			client := wire.NewChatV3Client(listen.FrameClient{Endpoint: endpoint, Server: fixtureServer(endpoint)}.WithDefaults(5*time.Second, MaxFrameBytes))
			window, err := client.GetHistoryWindow()
			if err != nil || window.Window == nil {
				t.Fatalf("history: %+v %v", window, err)
			}
			request := wire.RequestV3{Identity: acceptance.RequestIdentity{Key: "native-wait", HistoryEpoch: window.Window.HistoryEpoch},
				Target: wire.ChatTarget{Model: model}, Content: wire.ChatContent{Messages: []wire.ChatMessage{{Role: wire.RoleUser,
					Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "hi"}}}}}}
			a, err := client.Start(request)
			if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted || a.Request == "" {
				t.Fatalf("admission: %+v %v", a, err)
			}
			page, err := client.Observe(a.Request, 0, 256, 65536, 0)
			if err != nil || page.AtEnd || len(page.Events) != 1 || page.Events[0].Progress == nil || page.Events[0].Progress.Phase != wire.ChatProgressPhaseAuthorizing || posts.Load() != 0 {
				t.Fatalf("waiting page: %+v %v", page, err)
			}
			if again, err := client.Start(request); err != nil || again.Request != a.Request || again.Outcome != a.Outcome {
				t.Fatalf("same-key admission: %+v %v", again, err)
			}
			want, sent := wire.ChatResultOutcomeCompleted, int32(1)
			if cancelWhileWaiting {
				c, err := client.Cancel(a.Request)
				if err != nil || c.Outcome != wire.CancelOutcomeCancelled {
					t.Fatalf("cancel: %+v %v", c, err)
				}
				want, sent = wire.ChatResultOutcomeCancelled, 0
			}
			available.Store(true)
			close(changed)
			var end *wire.ChatResult
			for cursor, tries := page.Next, 0; tries < 8 && end == nil; tries++ {
				page, err = client.Observe(a.Request, cursor, 256, 65536, 1000)
				if err != nil || page.Outcome != wire.PageOutcomePage {
					t.Fatalf("terminal page: %+v %v", page, err)
				}
				for _, event := range page.Events {
					if event.End != nil {
						end = event.End
					}
				}
				cursor = page.Next
			}
			if end == nil || end.Outcome != want || posts.Load() != sent {
				t.Fatalf("terminal %+v, %d engine sends", end, posts.Load())
			}
		})
	}
}
