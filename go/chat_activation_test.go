package inference

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	rights "github.com/openabstractions/abstraction-rights/go/abstraction/rights/api"
	"github.com/openabstractions/abstraction-rights/go/service/enforce"
	router "github.com/openabstractions/abstraction-router/go"
)

type activationFixtureFailure string

func (e activationFixtureFailure) Error() string                 { return string(e) }
func (e activationFixtureFailure) ChatActivationFailure() string { return string(e) }

type activationFixtureLeaf struct {
	history atomic.Int32
	starts  atomic.Int32
}

func (f *activationFixtureLeaf) GetHistoryWindow() (wire.ChatHistoryRead, error) {
	f.history.Add(1)
	return wire.ChatHistoryRead{Outcome: wire.ChatHistoryOutcomeAvailable,
		Window: &acceptance.HistoryWindow{LogicalOwner: "fixture-activation", HistoryEpoch: "activation-epoch"}}, nil
}

func (f *activationFixtureLeaf) Start(wire.RequestV3) (wire.ChatAdmission, error) {
	f.starts.Add(1)
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: "fixture-activated"}, nil
}

func (*activationFixtureLeaf) Observe(_ string, cursor, _, _, _ int64) (wire.ChatPage, error) {
	finish := wire.FinishReasonStop
	event := wire.ChatEvent{Sequence: cursor, Kind: wire.ChatEventKindEnd, End: &wire.ChatResult{Outcome: wire.ChatResultOutcomeCompleted, FinishReason: &finish}}
	return wire.ChatPage{Outcome: wire.PageOutcomePage, Events: []wire.ChatEvent{event}, Next: cursor + 1, AtEnd: true}, nil
}

func (*activationFixtureLeaf) Cancel(string) (wire.ChatCancellation, error) {
	return wire.ChatCancellation{Outcome: wire.CancelOutcomeEnded}, nil
}

func TestChat3OwnsSelectedNativeActivationBeforeFinalRights(t *testing.T) {
	for _, test := range []struct {
		name     string
		outcome  wire.ChatResultOutcome
		cause    string
		forwards int32
		rechecks int32
	}{
		{"ready", wire.ChatResultOutcomeCompleted, "", 1, 2},
		{"renewed-before-launch", wire.ChatResultOutcomeCompleted, "", 1, 2},
		{"not-ready", wire.ChatResultOutcomeFailed, "not_ready", 0, 0},
		{"denied-after-ready", wire.ChatResultOutcomeFailed, "rights:denied", 0, 0},
		{"renewed-during-rights-refusal", wire.ChatResultOutcomeCompleted, "", 1, 2},
		{"denied-at-final-standing", wire.ChatResultOutcomeFailed, "rights:denied", 0, 1},
		{"renewed-during-standing-refusal", wire.ChatResultOutcomeCompleted, "", 1, 3},
		{"image-refused-after-ready", wire.ChatResultOutcomeFailed, "content:read:forbidden", 0, 0},
		{"renewed-during-image-refusal", wire.ChatResultOutcomeFailed, "content:read:forbidden", 0, 0},
		{"retired-before-forward", wire.ChatResultOutcomeFailed, "invalid", 0, 1},
		{"retired-during-final-standing", wire.ChatResultOutcomeFailed, "invalid", 0, 2},
		{"cancelled", wire.ChatResultOutcomeCancelled, "cancel", 0, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			leaf := &activationFixtureLeaf{}
			dispatcher := &wire.ChatV3Dispatcher{Handler: leaf}
			host := nativeChatDispatcherFixture(t, dispatcher.ExchangeFrame)
			host.BindingID = "fixture-native-registration"
			process, err := identity.SelfProcess()
			if err != nil {
				t.Fatal(err)
			}
			var pending, renewedBeforeLaunch, renewedDuringRefusal, retired atomic.Bool
			var current, launchDecisionPeer atomic.Pointer[identity.Peer]
			var launches, rechecks, finalReads, contentReads, inputAsks atomic.Int32
			entered, ready := make(chan struct{}), make(chan struct{})
			wait := func(ctx context.Context) error {
				if launches.Add(1) != 1 {
					return activationFixtureFailure("invalid")
				}
				if _, bounded := ctx.Deadline(); bounded {
					t.Error("launch inherited the Start deadline")
				}
				if test.name == "renewed-before-launch" && (!renewedBeforeLaunch.Load() || launchDecisionPeer.Load() != current.Load()) {
					t.Error("launch used a decision made before the caller renewed")
				}
				ReportExecutionProgress(ctx, string(wire.ChatProgressPhaseActivating))
				close(entered)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-ready:
				}
				if test.name == "not-ready" {
					return activationFixtureFailure("not_ready")
				}
				return nil
			}
			recheck := func(context.Context) (identity.Process, error) {
				rechecks.Add(1)
				if test.name == "retired-before-forward" || retired.Load() {
					return identity.Process{}, activationFixtureFailure("invalid")
				}
				return process, nil
			}
			digest := digestOf(pngOne)
			p, err := New(Config{
				Router:           router.New(host),
				ChatLogicalOwner: "fixture-activation-runtime",
				Admit: func(context.Context, *router.Host, string) (string, bool) {
					t.Error("accepted activation invoked generic Admit")
					return "invalid", false
				},
				WaitExecution: func(context.Context, *router.Host, string) ExecutionPreparation {
					t.Error("accepted activation invoked generic preparation")
					return ExecutionPreparation{Reason: "invalid"}
				},
				Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
					t.Error("native activation requested credentials")
					return nil, "unavailable"
				},
				Standing: func(context.Context, Subject, string, string) (string, error) {
					if rechecks.Load() > 0 {
						switch test.name {
						case "denied-at-final-standing":
							return "rights:denied", nil
						case "renewed-during-standing-refusal":
							if renewedDuringRefusal.CompareAndSwap(false, true) {
								current.Store(&identity.Peer{})
								return "rights:denied", nil
							}
						case "retired-during-final-standing":
							retired.Store(true)
						}
					}
					return "", nil
				},
				ResolveContent: func(ctx context.Context, subject Subject, requested string, _ int64) ([]byte, ContentOutcome) {
					read := contentReads.Add(1)
					if !pending.Load() || finalReads.Load() == 0 || PeerFromContext(ctx) != current.Load() || subject != caller || requested != digest {
						t.Error("content read did not follow ready and the renewed Rights decision")
					}
					if test.name == "renewed-during-image-refusal" && read == 1 {
						current.Store(&identity.Peer{})
					}
					return nil, ContentForbidden
				},
				AskInput: func(ctx context.Context, subject Subject, profile string) {
					inputAsks.Add(1)
					if PeerFromContext(ctx) != current.Load() || subject != caller || profile != InputImage {
						t.Error("input question used superseded caller evidence")
					}
				},
				Decide: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
					if offer, ok := ctx.(chatActivationOfferContext); ok {
						offer.OfferChatActivation(func(ctx context.Context, selected *router.Host) (func(context.Context) error, func(context.Context) (identity.Process, error)) {
							binding, known := enforce.ExpectedHostBinding(ctx, host.Name)
							if !known || binding != host.BindingID || selected != host {
								t.Error("activation captured the wrong selected registration")
								return nil, nil
							}
							return wait, recheck
						})
					} else if launches.Load() == 0 {
						launchDecisionPeer.Store(PeerFromContext(ctx))
						if test.name == "renewed-before-launch" && renewedBeforeLaunch.CompareAndSwap(false, true) {
							current.Store(&identity.Peer{})
						}
					}
					if pending.Load() {
						finalReads.Add(1)
						if PeerFromContext(ctx) != current.Load() {
							t.Error("final Rights read did not use the renewed caller")
						}
						if test.name == "denied-after-ready" {
							return "denied", nil
						}
						if test.name == "renewed-during-rights-refusal" && renewedDuringRefusal.CompareAndSwap(false, true) {
							current.Store(&identity.Peer{})
							guard, ok := ctx.(interface{ ChatDecisionCallerCurrent() bool })
							if !ok || guard.ChatDecisionCallerCurrent() {
								t.Error("obsolete decision was eligible to ask")
							}
							return "not_granted", nil
						}
					}
					return "permitted", nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			const fixtureBudget = 8 * time.Second
			ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
			defer cancel()
			peer := &identity.Peer{}
			current.Store(peer)
			startCtx, endStart := context.WithCancel(ctx)
			defer endStart()
			call := authorizingTestCaller{WithPeer(WithRoute(startCtx, RouteWindow, "fixture"), peer), &current}
			request := chat3RequestFixture()
			request.Target.Model = "fixture-chat"
			request.Identity.HistoryEpoch = p.GetChatHistoryWindow(caller).Window.HistoryEpoch
			imageReadCount := int32(0)
			switch test.name {
			case "image-refused-after-ready":
				imageReadCount = 1
			case "renewed-during-image-refusal":
				imageReadCount = 2
			}
			if imageReadCount != 0 {
				request.Content.Messages[0].Parts = append(request.Content.Messages[0].Parts, wire.ChatInputPart{
					Kind: wire.PartKindImage, Digest: digest, MediaType: "image/png",
				})
			}
			admission := p.StartV3(call, caller, request)
			endStart()
			if admission.Outcome != wire.ChatStartOutcomeAccepted || admission.Request == "" {
				t.Fatalf("admission: %+v", admission)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("the accepted operation did not start activation")
			}
			page := p.ObserveV3(ctx, caller, admission.Request, 0, 256, 65536, 0)
			if page.AtEnd || len(page.Events) != 1 || page.Events[0].Progress == nil || page.Events[0].Progress.Phase != wire.ChatProgressPhaseActivating {
				t.Fatalf("activation page: %+v", page)
			}
			op := p.visible(caller, admission.Request)
			// Probe well past the ordinary idle horizon without waiting in real time.
			const activationIdleProbe = time.Hour
			if op == nil || op.stopIdle(time.Now().Add(activationIdleProbe), time.Second) || p.active(caller) != 0 ||
				contentReads.Load() != 0 || leaf.history.Load() != 0 || leaf.starts.Load() != 0 {
				t.Fatal("activation used capacity, went idle, or reached the leaf before ready")
			}
			replay := authorizingTestCaller{WithPeer(WithRoute(ctx, RouteWindow, "fixture"), peer), &current}
			if duplicate := p.StartV3(replay, caller, request); duplicate.Request != admission.Request || duplicate.Outcome != admission.Outcome {
				t.Fatalf("activation replay: %+v", duplicate)
			}
			current.Store(&identity.Peer{})
			pending.Store(true)
			if test.name == "cancelled" {
				if stopped := p.CancelV3(ctx, caller, admission.Request); stopped.Outcome != wire.CancelOutcomeCancelled {
					t.Fatalf("cancel: %+v", stopped)
				}
			}
			close(ready)
			var end *wire.ChatResult
			for end == nil && ctx.Err() == nil {
				page = p.ObserveV3(ctx, caller, admission.Request, page.Next, 256, 65536, 1000)
				for _, event := range page.Events {
					if event.Progress != nil && event.Progress.Phase == wire.ChatProgressPhaseActivating {
						t.Fatal("activation progress repeated")
					}
					if event.End != nil {
						end = event.End
					}
				}
			}
			if end == nil || end.Outcome != test.outcome || end.Cause != test.cause || launches.Load() != 1 ||
				rechecks.Load() != test.rechecks || leaf.history.Load() != test.forwards || leaf.starts.Load() != test.forwards {
				t.Fatalf("terminal=%+v launch=%d rechecks=%d history=%d starts=%d", end, launches.Load(), rechecks.Load(), leaf.history.Load(), leaf.starts.Load())
			}
			if test.cause == "rights:denied" && (end.Refusal == nil || end.Refusal.Source != rights.RefusalSourceRights ||
				end.Refusal.Action != ActionComplete || end.Refusal.Decision != rights.RefusalDecisionDenied || finalReads.Load() == 0) {
				t.Fatalf("final denial detail: %+v", end)
			}
			if imageReadCount != 0 && (contentReads.Load() != imageReadCount || inputAsks.Load() != 1) {
				t.Fatalf("image reads=%d want %d; input asks=%d want one", contentReads.Load(), imageReadCount, inputAsks.Load())
			}
		})
	}
}
