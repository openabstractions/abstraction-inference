package gateway

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	router "github.com/openabstractions/abstraction-router/go"
)

type authorizingWindowBound struct {
	Bound
	peer    *identity.Peer
	subject inference.Subject
	err     error
}

func (b *authorizingWindowBound) Subject() inference.Subject { return b.subject }
func (b *authorizingWindowBound) Peer() *identity.Peer       { return b.peer }
func (b *authorizingWindowBound) Recheck() error             { return b.err }

func localChatWindowCaller(t *testing.T) *loopbackBound {
	t.Helper()
	if !identity.LoopbackCeiling().Bindable {
		t.Skip("current platform cannot bind a local TCP peer")
	}
	self, err := identity.Self()
	if err != nil {
		t.Fatal(err)
	}
	account, err := self.Account()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	client, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	bound, err := BindLoopback(conn, time.Now(), account)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bound.Close() })
	return bound.(*loopbackBound)
}

func TestChatOperationCallerKeepsWindowOwnerAcrossProofRenewal(t *testing.T) {
	bound := localChatWindowCaller(t)
	owner := &authorizingWindowBound{Bound: bound, peer: bound.Peer(), subject: bound.Subject()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	check, commit := (chatAdmissionCaller{ctx, owner}).ChatOperationCaller()
	if commit != nil {
		t.Fatal("foreign Bound unexpectedly supplied a pending standing fence")
	}
	if check() != owner.peer {
		t.Fatal("original verified owner was refused")
	}
	renewed := *owner.peer
	owner.peer = &renewed
	if check() != &renewed {
		t.Fatal("same captured owner with fresh proof was refused")
	}
	owner.err = identity.ErrPeerMoved
	if check() != nil {
		t.Fatal("moved occurrence was admitted")
	}
	owner.err = nil
	owner.subject.Program += "-different"
	if check() != nil {
		t.Fatal("different verified subject replaced the captured owner")
	}
	owner.subject = bound.Subject()
	cancel()
	if check() != nil {
		t.Fatal("closed Window lifetime retained authority")
	}
}

func TestWindowPermissionCaptureNeedsItsOwnObservation(t *testing.T) {
	bound := localChatWindowCaller(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	current, retain, matches, _ := (chatAdmissionCaller{ctx, bound}).ChatPermissionProofOwner()
	if !current(bound.Peer()) || matches(ctx) || !matches(chatObservationCaller{ctx, bound}) {
		t.Fatal("only the original verified Window observation may supply a capture")
	}
	pin, err := retain(bound.Peer())
	if err != nil || pin == nil {
		t.Fatalf("the verified Window could not retain its caller: %v", err)
	}
	defer pin.Close()
	if _, err := retain(&identity.Peer{}); err == nil {
		t.Fatal("an unrelated peer supplied a Window pin")
	}
	other, stopOther := context.WithCancel(t.Context())
	defer stopOther()
	if matches(chatObservationCaller{other, bound}) {
		t.Fatal("a different request on the same connection supplied a capture")
	}
	capture := bound.newest.Load()
	dead := *capture
	dead.expires = time.Unix(1, 0)
	bound.newest.Store(&dead)
	if current(bound.Peer()) {
		t.Fatal("an expired capture still supplied its peer")
	}
	bound.newest.Store(capture)
	cancel()
	if current(bound.Peer()) || matches(chatObservationCaller{ctx, bound}) {
		t.Fatal("a closed Window request retained its caller capture")
	}
}

type windowStandingCheckKey struct{}
type windowRightsChange <-chan struct{}

func (windowRightsChange) Error() string { return "rights:unavailable" }

func (w windowRightsChange) AwaitRightsChange(ctx context.Context, _ bool, _ <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-w:
		return ctx.Err() == nil
	}
}

type noWindowUpstream struct{ t *testing.T }

func (n noWindowUpstream) RoundTrip(*http.Request) (*http.Response, error) {
	n.t.Error("refused pending chat reached the upstream")
	return nil, errors.New("unexpected fixture upstream")
}

func TestWindowPendingStandingNeedsCurrentBoundCaller(t *testing.T) {
	bound := localChatWindowCaller(t)
	subject, original := bound.Subject(), bound.Peer()
	const model = "window-model"
	host := router.OpenAICompatible("window-host", "http://window-fixture.invalid", "/v1", []string{model})
	host.BindingID = "window-host-binding"
	const fixtureBudget = 8 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
	defer cancel()
	allowed := make(chan struct{})
	type pendingStanding struct {
		ctx  context.Context
		peer *identity.Peer
	}
	pending := make(chan pendingStanding)
	release := make(chan struct{})
	var reads atomic.Int32
	var renewed *identity.Peer
	renew := func() {
		// Obtain a fresh authenticated capture of this same socket. Install
		// it under the real Window owner lock, as Recheck does on expiry.
		binding, err := identity.BindLoopback(bound.conn, &identity.Options{ConnectedAt: bound.acceptedAt})
		if err != nil {
			t.Fatal(err)
		}
		peer, observed, rung, err := subjectOf(binding)
		if err != nil || observed != subject || peer == original {
			_ = binding.Close()
			t.Fatalf("fresh capture did not retain the same Window subject: %v", err)
		}
		bound.mu.Lock()
		prior := bound.binding
		bound.binding, bound.peer, bound.rung = binding, peer, rung
		bound.newest.Store(&loopbackGeneration{peer: peer, expires: binding.EvidenceValidUntil()})
		bound.mu.Unlock()
		_ = prior.Close()
		renewed = peer
	}
	p, err := inference.New(inference.Config{
		Router:           router.New(host),
		ChatLogicalOwner: "fixture-window",
		LocalHTTP: func(context.Context, *router.Host) (*http.Client, error) {
			return &http.Client{Transport: noWindowUpstream{t}}, nil
		},
		Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
			t.Error("local chat applied credentials")
			return nil, "unavailable"
		},
		Decide: func(context.Context, inference.Subject, string, string) (string, error) {
			select {
			case <-allowed:
				return "permitted", nil
			default:
				return "unavailable", windowRightsChange(allowed)
			}
		},
		Standing: func(ctx context.Context, _ inference.Subject, _, _ string) (string, error) {
			if check, _ := ctx.Value(windowStandingCheckKey{}).(string); check != "" {
				if check == "renew" {
					if inference.PeerFromContext(ctx) != original {
						t.Error("first standing check did not use the original proof")
					}
					renew()
				} else if inference.PeerFromContext(ctx) != renewed {
					t.Error("second standing check did not use the fresh proof")
				}
				return "rights:denied", nil
			}
			if _, preparing := ctx.(interface{ ObserveRightsRecovery() }); preparing && reads.Add(1)%2 == 0 {
				select {
				case pending <- pendingStanding{ctx, inference.PeerFromContext(ctx)}:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				select {
				case <-release:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			return "", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	history := p.GetChatHistoryWindow(subject)
	if history.Window == nil {
		t.Fatalf("history: %+v", history)
	}
	a := p.StartV4(chatAdmissionCaller{routed(ctx, bound), bound}, subject, wire.RequestV4{
		Identity: acceptance.RequestIdentity{Key: "window-standing", HistoryEpoch: history.Window.HistoryEpoch},
		Target:   wire.ChatTarget{Model: model},
		Content: wire.ChatContentV4{Messages: []wire.ChatMessage{{Role: wire.RoleUser,
			Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "ordinary pending chat"}}}}},
	})
	if a.Outcome != wire.ChatStartOutcomeAccepted || a.Request == "" {
		t.Fatalf("start: %+v", a)
	}
	awaitPending := func(peer *identity.Peer) pendingStanding {
		t.Helper()
		select {
		case work := <-pending:
			if work.peer != peer {
				t.Fatal("pending standing used different caller evidence")
			}
			return work
		case <-ctx.Done():
			t.Fatal("chat never entered the pending standing check")
			return pendingStanding{}
		}
	}
	close(allowed)
	first := awaitPending(original)
	if err := p.RecheckChecked(context.WithValue(ctx, windowStandingCheckKey{}, "renew")); err != nil {
		t.Fatal(err)
	}
	if first.ctx.Err() != nil || renewed == nil {
		t.Fatal("the superseded refusal cancelled the pending chat")
	}
	select {
	case release <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("the first pending check did not release")
	}
	awaitPending(renewed)
	if err := p.RecheckChecked(context.WithValue(ctx, windowStandingCheckKey{}, "current")); err != nil {
		t.Fatal(err)
	}
	for cursor := int64(0); ctx.Err() == nil; {
		page := p.ObserveV3(ctx, subject, a.Request, cursor, 256, 65536, 1000)
		if page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observe: %+v", page)
		}
		for _, event := range page.Events {
			if event.End != nil {
				if event.End.Outcome != wire.ChatResultOutcomeFailed || event.End.Cause != "rights:denied" || event.End.Refusal == nil {
					t.Fatalf("current refusal: %+v", event.End)
				}
				return
			}
		}
		cursor = page.Next
	}
	t.Fatal("the current refusal did not settle the chat")
}
