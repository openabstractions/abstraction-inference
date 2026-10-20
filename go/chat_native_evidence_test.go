package inference

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	router "github.com/openabstractions/abstraction-router/go"
)

func TestNativeChatPermissionCaptureUsesItsExistingExpiry(t *testing.T) {
	before := time.Unix(100, 0)
	expiry := before.Add(time.Second)
	peer := &identity.Peer{}
	session := make(chan struct{})
	n := newNativeChatCaller(nativeChatEvidence{peer: peer, boundAt: before, expiry: expiry, session: session}, caller, func() {})
	t.Cleanup(n.close)
	capture := n.newest.Load()
	if !capture.validAt(peer, before) || capture.validAt(peer, expiry) || n.newest.Load() != capture {
		t.Fatal("the same capture should become invalid at its existing deadline")
	}
	close(session)
	if capture.validAt(peer, before) {
		t.Fatal("a closed captured session supplied caller proof")
	}
}

type permissionLivenessFixture struct {
	calls int
	err   error
}

func (p *permissionLivenessFixture) Alive() (bool, error) {
	p.calls++
	return p.err == nil, p.err
}

func (*permissionLivenessFixture) Check(identity.Need) error { return nil }
func (*permissionLivenessFixture) Close() error              { return nil }

func TestNativeChatPermissionQueriesOnlyTheCurrentUnexpiredPin(t *testing.T) {
	before := time.Unix(100, 0)
	expiry := before.Add(time.Second)
	peer := &identity.Peer{}
	pin := &permissionLivenessFixture{}
	generation := &nativeChatGeneration{peer: peer, expires: expiry, pin: pin}
	if generation.validAt(&identity.Peer{}, before) || generation.validAt(peer, expiry) || pin.calls != 0 {
		t.Fatal("an old or expired capture queried the retained process")
	}
	if !generation.validAt(peer, before) || pin.calls != 1 {
		t.Fatal("a current capture did not query its retained process once")
	}
	pin.err = identity.ErrNoBinding
	if generation.validAt(peer, before) || pin.calls != 2 {
		t.Fatal("an uncertain retained process agreed to the permission edit")
	}
	generation.pin = nil
	if generation.validAt(peer, before) {
		t.Fatal("a missing retained process supplied liveness")
	}
}

func TestNativeChatEvidenceWaitsForANewerAuthenticatedCapture(t *testing.T) {
	base := time.Unix(100, 0)
	now := base
	clock := func() time.Time { return now }
	firstSession, latestSession := make(chan struct{}), make(chan struct{})
	original := nativeChatEvidence{peer: &identity.Peer{}, boundAt: base, expiry: base.Add(time.Minute), session: firstSession}
	stopped := make(chan struct{})
	n := newNativeChatCaller(original, caller, func() { close(stopped) })
	t.Cleanup(n.close)
	if peer, _ := n.read(clock); peer != original.peer {
		t.Fatal("original authenticated evidence was unavailable")
	}
	now = original.expiry
	peer, previous := n.read(clock)
	if peer != nil || previous == nil {
		t.Fatal("expiry did not leave the same operation waiting")
	}
	if n.commitCurrent(original.peer, clock, func() { t.Fatal("expired evidence dispatched") }) {
		t.Fatal("expired evidence was accepted")
	}
	n.mu.Lock()
	n.replaceLocked(original, clock)
	n.mu.Unlock()
	select {
	case <-previous:
		t.Fatal("reused capture extended its own evidence")
	default:
	}
	newest := nativeChatEvidence{peer: &identity.Peer{}, boundAt: now, expiry: now.Add(time.Minute), session: latestSession}
	n.mu.Lock()
	n.replaceLocked(newest, clock)
	n.mu.Unlock()
	select {
	case <-previous:
	default:
		t.Fatal("newer evidence did not wake its operation")
	}
	if peer, _ := n.read(clock); peer != newest.peer {
		t.Fatal("current evidence did not replace the expired capture")
	}
	if n.commitCurrent(original.peer, clock, func() { t.Fatal("replaced evidence dispatched") }) {
		t.Fatal("replaced evidence was accepted")
	}
	dispatched := false
	if !n.commitCurrent(newest.peer, clock, func() { dispatched = true }) || !dispatched {
		t.Fatal("current evidence could not commit")
	}
	close(firstSession)
	if peer, _ := n.read(clock); peer != newest.peer {
		t.Fatal("closing a prior session affected the current caller")
	}
	close(latestSession)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("last caller session closed without stopping its operation")
	}
}

type changedNativeChatPin struct {
	moved  bool
	closed int
}

func (p *changedNativeChatPin) Alive() (bool, error) { return p.closed == 0, nil }
func (p *changedNativeChatPin) Check(identity.Need) error {
	if p.moved {
		return identity.ErrPeerMoved
	}
	return nil
}
func (p *changedNativeChatPin) Close() error { p.closed++; return nil }

func TestNativeChatEvidenceChecksTheHeldOccurrenceBeforeDispatch(t *testing.T) {
	base := time.Unix(100, 0)
	clock := func() time.Time { return base }
	originalPin, freshPin := &changedNativeChatPin{}, &changedNativeChatPin{}
	original := nativeChatEvidence{peer: &identity.Peer{}, boundAt: base, expiry: base.Add(time.Minute), pin: originalPin}
	n := newNativeChatCaller(original, caller, func() {})
	t.Cleanup(n.close)
	if peer, _ := n.read(clock); peer != original.peer {
		t.Fatal("original authenticated evidence was unavailable")
	}
	originalPin.moved = true
	peer, changed := n.read(clock)
	if peer != nil || changed == nil || n.commitCurrent(original.peer, clock, func() { t.Fatal("changed occurrence reached dispatch") }) {
		t.Fatal("live process with changed occurrence did not wait for evidence")
	}
	newest := nativeChatEvidence{peer: &identity.Peer{}, boundAt: base.Add(time.Second), expiry: base.Add(time.Minute), pin: freshPin}
	n.mu.Lock()
	n.replaceLocked(newest, clock)
	n.mu.Unlock()
	select {
	case <-changed:
	default:
		t.Fatal("fresh authenticated evidence did not wake the holder")
	}
	dispatched := false
	if !n.commitCurrent(newest.peer, clock, func() { dispatched = true }) || !dispatched {
		t.Fatal("fresh authenticated evidence did not restore dispatch")
	}
	n.close()
	n.close()
	if originalPin.closed != 1 || freshPin.closed != 1 {
		t.Fatalf("pin close counts after renewal and double Close: %d / %d", originalPin.closed, freshPin.closed)
	}
}

func TestNativeChatSessionCloseCancelsAcrossFirstDispatch(t *testing.T) {
	for _, afterSend := range []bool{false, true} {
		name := "before-dispatch"
		if afterSend {
			name = "after-dispatch"
		}
		t.Run(name, func(t *testing.T) {
			const model = "fixture-model"
			sent := make(chan struct{}, 1)
			engineCanceled := make(chan struct{}, 1)
			fixtureDone := make(chan struct{})
			var sends atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
					http.NotFound(w, r)
					return
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					http.Error(w, "fixture could not read request", http.StatusBadRequest)
					return
				}
				sends.Add(1)
				select {
				case sent <- struct{}{}:
				default:
				}
				select {
				case <-r.Context().Done():
					select {
					case engineCanceled <- struct{}{}:
					default:
					}
				case <-fixtureDone:
				}
			}))
			t.Cleanup(func() { close(fixtureDone); server.Close() })
			host := router.OpenAICompatible("fixture-native-session", server.URL, "/v1", []string{model})
			host.BindingID = "held-registration"
			p, err := New(Config{Router: router.New(host), LocalHTTP: fixtureEngineHTTP(nil), ChatLogicalOwner: "fixture-chat",
				Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil },
				Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
					return nil, "unavailable"
				}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			session, available := make(chan struct{}), make(chan struct{})
			request := chat3RequestFixture()
			request.Target.Model = model
			request.Identity.HistoryEpoch = p.GetChatHistoryWindow(caller).Window.HistoryEpoch
			op := newOperation("fixture-chat", caller, host, model, "", p.cfg.RetainedDeltas, time.Now())
			op.authorizing = true
			op.chat3 = &chat3Run{request: chatversion.Up(request), body: chat3Digest{1}}
			op.chat3.nativeCaller = newNativeChatCaller(nativeChatEvidence{peer: &identity.Peer{}, boundAt: time.Now(), session: session}, caller, func() { op.stop("cancel") })
			t.Cleanup(op.chat3.nativeCaller.close)
			_, callerChanged := op.chat3.nativeCaller.read(time.Now)
			var start startAdmission
			runCtx := p.prepareStart(ctx, &start, op)
			if owner, _, reason := p.commitChat3(ctx, &start, op.chat3); !owner {
				t.Fatalf("operation identity: %s", reason)
			}
			if outcome, reason := p.publishAuthorizingChat(ctx, op, true); outcome != wire.StartOutcomeAccepted {
				t.Fatalf("publish: %s %s", outcome, reason)
			}
			p.chat3History.complete(op.chat3.history, wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: op.id}, time.Now())
			req := wire.Request{Model: model, Messages: []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{{Kind: wire.PartKindText, Text: "hi"}}}}}
			go p.runAuthorizingChat(runCtx, op, req, authorizingTestChange(available), adapterFor(router.WireOpenAICompatible), chatOperationCaller{}, callerChanged)
			wantSends := int32(0)
			if afterSend {
				close(available)
				select {
				case <-sent:
				case <-ctx.Done():
					t.Fatal("operation did not reach its engine")
				}
				wantSends = 1
			}
			close(session)
			select {
			case <-op.finished:
			case <-ctx.Done():
				t.Fatal("last connection did not cancel its operation")
			}
			if outcome, ended := op.endedOutcome(); !ended || outcome != wire.ReplyOutcomeCancelled || sends.Load() != wantSends {
				t.Fatalf("terminal %s with %d engine sends", outcome, sends.Load())
			}
			if afterSend {
				select {
				case <-engineCanceled:
				case <-ctx.Done():
					t.Fatal("the engine connection did not observe cancellation")
				}
			}
		})
	}
}
