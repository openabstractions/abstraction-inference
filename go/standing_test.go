package inference

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
	"github.com/openabstractions/abstraction-rights/go/service/enforce"
	router "github.com/openabstractions/abstraction-router/go"
)

type standingAuthorityKey struct{}

func TestRecheckKeepsPendingAndRunningHostBindingsDistinct(t *testing.T) {
	const name = "same-host"
	prior := &router.Host{Name: name, BindingID: "fixture-prior"}
	current := &router.Host{Name: name, BindingID: "fixture-current"}
	running := newOperation("running", caller, prior, "fixture-model", "", 1, time.Now())
	pending := newOperation("pending", caller, current, "fixture-model", "", 1, time.Now())
	running.cancel, pending.cancel = func() {}, func() {}
	decisions := map[string]int{}
	p := &Provider{ops: map[string]*operation{running.id: running}, pendingStarts: map[*operation]struct{}{pending: {}},
		cfg: Config{Standing: func(ctx context.Context, subject Subject, host, credential string) (string, error) {
			binding, selected := enforce.ExpectedHostBinding(ctx, host)
			if !selected || host != name || subject != caller || credential != "" {
				t.Fatalf("incorrect standing binding: %q, %q, %t", host, binding, selected)
			}
			decisions[binding]++
			if binding == prior.BindingID {
				return "rights:not_granted", nil
			}
			return "", nil
		}}}
	if err := p.RecheckChecked(t.Context()); err != nil {
		t.Fatal(err)
	}
	if decisions[prior.BindingID] != 1 || decisions[current.BindingID] != 1 || running.stopped() != "rights:not_granted" || pending.stopped() != "" {
		t.Fatalf("standing decisions %v, running %q, pending %q", decisions, running.stopped(), pending.stopped())
	}
}

func TestPendingNativeStandingRefusalFollowsRenewedEvidence(t *testing.T) {
	base := time.Unix(100, 0)
	now := func() time.Time { return base.Add(time.Second) }
	original := nativeChatEvidence{peer: &identity.Peer{}, boundAt: base, expiry: base.Add(time.Minute), session: make(chan struct{})}
	newest := nativeChatEvidence{peer: &identity.Peer{}, boundAt: now(), expiry: base.Add(time.Minute), session: make(chan struct{})}
	native := newNativeChatCaller(original, caller, func() {})
	t.Cleanup(native.close)
	op := newOperation("fixture-native", caller, &router.Host{Name: "owned", BindingID: "fixture-binding"}, "model", "", 1, base)
	op.chat3 = &chat3Run{nativeCaller: native}
	op.authorizing = true
	op.peer = original.peer
	op.pendingChat = &pendingChatStanding{peer: original.peer, native: native}
	cancels := 0
	op.cancel = func() {
		cancels++
		if !native.mu.TryLock() {
			t.Fatal("cancellation ran while the caller evidence lock was held")
		}
		native.mu.Unlock()
	}
	var observed []*identity.Peer
	p := &Provider{pendingStarts: map[*operation]struct{}{op: {}}, cfg: Config{
		Now: now,
		Standing: func(ctx context.Context, subject Subject, _, _ string) (string, error) {
			if subject != caller {
				t.Fatal("standing used another subject")
			}
			peer := PeerFromContext(ctx)
			observed = append(observed, peer)
			if peer == original.peer {
				native.mu.Lock()
				native.replaceLocked(newest, now)
				native.mu.Unlock()
			}
			return "rights:denied", nil
		},
	}}
	if err := p.RecheckChecked(t.Context()); err != nil || op.stopped() != "" || cancels != 0 {
		t.Fatalf("superseded refusal changed the pending operation: stop=%q cancels=%d err=%v", op.stopped(), cancels, err)
	}
	p.releasePendingStart(op, nil)
	op.peer = newest.peer
	op.pendingChat = &pendingChatStanding{peer: newest.peer, native: native}
	p.pendingStarts[op] = struct{}{}
	if err := p.RecheckChecked(t.Context()); err != nil || op.stopped() != "rights:denied" || cancels != 1 {
		t.Fatalf("current refusal did not settle: stop=%q cancels=%d err=%v", op.stopped(), cancels, err)
	}
	if !slices.Equal(observed, []*identity.Peer{original.peer, newest.peer}) {
		t.Fatalf("standing used unexpected evidence: %v", observed)
	}
}

func TestPendingWindowStandingRefusalMatchesItsAdmission(t *testing.T) {
	peer := &identity.Peer{}
	var cancels, reads int
	op := newOperation("fixture-window", caller, &router.Host{Name: "owned", BindingID: "fixture-binding"}, "model", "", 1, time.Now())
	op.authorizing, op.chat3, op.peer = true, &chat3Run{}, peer
	op.cancel = func() { cancels++ }
	first := chatOperationCaller{
		read: func() *identity.Peer { return peer },
		commit: func(expected *identity.Peer, record func()) bool {
			if expected != peer {
				t.Fatal("standing used different Window evidence")
			}
			record()
			return true
		},
	}
	op.pendingChat = &pendingChatStanding{peer: peer, caller: first}
	p := &Provider{pendingStarts: map[*operation]struct{}{op: {}}}
	p.cfg.Standing = func(context.Context, Subject, string, string) (string, error) {
		reads++
		if reads == 1 {
			p.releasePendingStart(op, nil)
			if op.pendingChat != nil {
				t.Fatal("the released admission retained its Window")
			}
			op.pendingChat = &pendingChatStanding{peer: peer, caller: first}
			p.pendingStarts[op] = struct{}{}
		}
		return "rights:denied", nil
	}
	if err := p.RecheckChecked(t.Context()); err != nil || op.stopped() != "" || cancels != 0 {
		t.Fatalf("the prior pending admission stopped its successor: %q, cancels=%d, err=%v", op.stopped(), cancels, err)
	}
	if err := p.RecheckChecked(t.Context()); err != nil || op.stopped() != "rights:denied" || cancels != 1 {
		t.Fatalf("the current pending admission did not settle: %q, cancels=%d, err=%v", op.stopped(), cancels, err)
	}
}

func TestPendingStandingSnapshotKeepsItsAttempt(t *testing.T) {
	for _, callerKind := range []string{"native", "window"} {
		for _, transition := range []string{"released", "replaced"} {
			t.Run(callerKind+"/"+transition, func(t *testing.T) {
				peer := &identity.Peer{}
				now := time.Now()
				proof := pendingChatStanding{peer: peer}
				if callerKind == "native" {
					proof.native = newNativeChatCaller(nativeChatEvidence{
						peer: peer, boundAt: now, session: make(chan struct{}),
					}, caller, func() {})
					t.Cleanup(proof.native.close)
				} else {
					proof.caller = chatOperationCaller{
						read: func() *identity.Peer { return peer },
						commit: func(expected *identity.Peer, record func()) bool {
							if expected != peer {
								t.Fatal("standing used different Window evidence")
							}
							record()
							return true
						},
					}
				}
				host := &router.Host{Name: "owned", BindingID: "fixture-binding"}
				p := &Provider{cfg: Config{Now: func() time.Time { return now }}, pendingStarts: map[*operation]struct{}{}}
				var ops []*operation
				var cancels int
				for _, id := range []string{"one", "two"} {
					op := newOperation(id, caller, host, "model", "", 1, now)
					op.authorizing, op.chat3, op.peer = true, &chat3Run{nativeCaller: proof.native}, peer
					initial := proof
					op.pendingChat = &initial
					op.cancel = func() { cancels++ }
					ops = append(ops, op)
					p.pendingStarts[op] = struct{}{}
				}
				reads := 0
				p.cfg.Standing = func(ctx context.Context, _ Subject, _, _ string) (string, error) {
					if PeerFromContext(ctx) != peer {
						t.Fatal("standing changed the admitted peer")
					}
					reads++
					if reads == 1 {
						// Both entries were snapshotted. This changes one before
						// its standing read and the other during that read.
						for _, op := range ops {
							p.releasePendingStart(op, nil)
							if transition == "replaced" {
								next := proof
								op.pendingChat = &next
								p.pendingStarts[op] = struct{}{}
							}
						}
					}
					return "rights:denied", nil
				}
				if err := p.RecheckChecked(t.Context()); err != nil || reads != 1 || cancels != 0 {
					t.Fatalf("stale snapshot settled an attempt: reads=%d cancels=%d err=%v", reads, cancels, err)
				}
				for _, op := range ops {
					if op.stopped() != "" {
						t.Fatalf("stale snapshot stopped %s: %q", op.id, op.stopped())
					}
				}
				if transition == "replaced" {
					if err := p.RecheckChecked(t.Context()); err != nil || reads != 2 || cancels != 2 {
						t.Fatalf("same-peer new attempts did not settle: reads=%d cancels=%d err=%v", reads, cancels, err)
					}
				}
			})
		}
	}
}

func TestRecheckCheckedPreservesUnavailableAndReportsDeadline(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprint(deadline), func(t *testing.T) {
			unavailable := errors.New("cannot read standing decision")
			p := &Provider{ops: map[string]*operation{}, cfg: Config{Standing: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
				if deadline {
					<-ctx.Done()
					return "rights:denied", nil
				}
				return "", unavailable
			}}}
			op := newOperation("live", caller, &router.Host{Name: "owned"}, "model", "", 1, time.Now())
			op.cancel = func() {}
			p.ops[op.id] = op
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()
			err := p.RecheckChecked(ctx)
			if err == nil || deadline && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("checked result: %v", err)
			}
			if op.stopped() != "" {
				t.Fatal("uncertain decision stopped operation")
			}
			p.cfg.Standing = func(context.Context, Subject, string, string) (string, error) { return "rights:denied", nil }
			if err := p.RecheckChecked(t.Context()); err != nil || op.stopped() != "rights:denied" {
				t.Fatalf("refusal not settled: %q %v", op.stopped(), err)
			}
		})
	}
}

func TestRemoteOperationStandingRetainsValuesAndCurrentCancellation(t *testing.T) {
	p := &Provider{}
	ingress, cancelIngress := context.WithCancel(WithRemote(context.WithValue(context.Background(), standingAuthorityKey{}, "original"), "peer", "tls"))
	op := newOperation("owned", caller, &router.Host{Name: "owned"}, "model", "", 1, time.Now())
	p.bindOperation(ingress, op)
	cancelIngress()
	current, cancelCurrent := context.WithDeadline(context.WithValue(context.Background(), standingAuthorityKey{}, "foreign"), time.Now().Add(time.Hour))
	defer cancelCurrent()
	standing := op.standingContext(current)
	if standing.Value(standingAuthorityKey{}) != "original" || standing.Err() != nil || standing.Done() != current.Done() {
		t.Fatal("ingress lifetime or foreign authority retained")
	}
	got, ok := standing.Deadline()
	want, wantOK := current.Deadline()
	if !ok || !wantOK || !got.Equal(want) {
		t.Fatal("current deadline lost")
	}
	cancelCurrent()
	if standing.Err() != context.Canceled {
		t.Fatal("current cancellation lost")
	}
	legacy := newOperation("legacy", caller, op.host, "model", "", 1, time.Now())
	p.bindOperation(WithRemote(context.Background(), "peer", "tls"), legacy)
	if legacy.standingContext(current).Value(standingAuthorityKey{}) != nil {
		t.Fatal("legacy operation borrowed current authority")
	}
}

// A local operation's standing names the process it was admitted for, so a
// decision about a program whose image several processes share names the
// one that asked. An operation admitted without a peer names none.
func TestLocalOperationStandingNamesTheAdmittedPeer(t *testing.T) {
	admitted := &identity.Peer{}
	var seen []*identity.Peer
	p := &Provider{ops: map[string]*operation{}, cfg: Config{Standing: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
		seen = append(seen, PeerFromContext(ctx))
		return "", nil
	}}}
	op := newOperation("local", caller, &router.Host{Name: "owned"}, "model", "", 1, time.Now())
	op.cancel = func() {}
	p.bindOperation(WithPeer(context.Background(), admitted), op)
	p.ops[op.id] = op
	if err := p.RecheckChecked(t.Context()); err != nil || len(seen) != 1 || seen[0] != admitted {
		t.Fatalf("standing peers %v, error %v", seen, err)
	}
	bare := newOperation("bare", caller, op.host, "model", "", 1, time.Now())
	p.bindOperation(context.Background(), bare)
	pass, cancel := context.WithCancel(WithPeer(t.Context(), admitted))
	defer cancel()
	current := bare.standingContext(pass)
	if PeerFromContext(current) != nil || current.Done() != pass.Done() {
		t.Fatal("an operation admitted without a peer borrowed one or lost the pass context")
	}
}

func TestRemoteRecheckDoesNotShareDistinctOperationAuthorities(t *testing.T) {
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprint(remote), func(t *testing.T) {
			calls := map[string]int{}
			p := &Provider{ops: map[string]*operation{}, cfg: Config{Standing: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
				value, _ := ctx.Value(standingAuthorityKey{}).(string)
				calls[value]++
				if value == "minimum-two" {
					return "rights:unavailable", nil
				}
				return "", nil
			}}}
			for _, value := range []string{"minimum-one", "minimum-two"} {
				op := newOperation(value, caller, &router.Host{Name: "same"}, "model", "", 1, time.Now())
				op.cancel = func() {}
				ctx := context.Background()
				if remote {
					ctx = WithRemote(context.WithValue(ctx, standingAuthorityKey{}, value), "peer", "tls")
				}
				p.bindOperation(ctx, op)
				p.ops[value] = op
			}
			p.Recheck(context.Background())
			if remote {
				if calls["minimum-one"] != 1 || calls["minimum-two"] != 1 || p.ops["minimum-one"].stopped() != "" || p.ops["minimum-two"].stopped() != "rights:unavailable" {
					t.Fatalf("remote decisions=%v", calls)
				}
			} else if calls[""] != 1 {
				t.Fatalf("local dedup changed: %v", calls)
			}
		})
	}
}

func TestRemoteStandingOfUsesCurrentEvaluationContext(t *testing.T) {
	p := &Provider{}
	op := newOperation("owned", caller, &router.Host{Name: "owned"}, "model", "", 1, time.Now())
	ingress, cancel := context.WithCancel(WithRemote(context.WithValue(context.Background(), standingAuthorityKey{}, "authority"), "peer", "tls"))
	p.bindOperation(ingress, op)
	cancel()
	current, stop := context.WithCancel(context.Background())
	stop()
	p.cfg.Standing = func(ctx context.Context, _ Subject, _, _ string) (string, error) {
		if ctx.Err() != context.Canceled || ctx.Done() != current.Done() || ctx.Value(standingAuthorityKey{}) != "authority" {
			t.Fatal("standing used ingress lifecycle")
		}
		return "", nil
	}
	if _, err := p.standingOf(current, op); err == nil {
		t.Fatal("canceled recheck accepted")
	}
}

// INF-A6: a live session is decided again for each input. After its rule is
// revoked the next Append reads closed, nothing more reaches the upstream
// session, and the session ends cancelled with the refusal. The decision
// names the session's server credential, which this runtime applied.
func TestARevokedLiveSessionRefusesItsNextInput(t *testing.T) {
	f := newLiveFixture(t, false)
	ctx := context.Background()
	a := f.p.StartLive(ctx, caller, liveRequest())
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatal(a)
	}
	pcm := make([]byte, 9600)
	if got := f.p.AppendLive(ctx, caller, a.Operation, 0, pcm); got.Outcome != wire.LiveInputOutcomeAccepted {
		t.Fatalf("a permitted append read %+v", got)
	}
	f.standing.set("rights:denied", false)
	if got := f.p.AppendLive(ctx, caller, a.Operation, 1, pcm); got.Outcome != wire.LiveInputOutcomeClosed {
		t.Fatalf("an append after the revoke read %+v", got)
	}
	if got := f.p.CommitLive(ctx, caller, a.Operation); got.Outcome != wire.LiveInputOutcomeClosed {
		t.Fatalf("a commit after the revoke read %+v", got)
	}
	end, _ := liveEnd(t, f.p, a.Operation)
	if end.Outcome != wire.ReplyOutcomeCancelled || end.Reason != "rights:denied" || end.Delivery.Digest != "" {
		t.Fatalf("revoked session ended %+v", end)
	}
	if f.appends.Load() != 1 || f.commits.Load() != 0 {
		t.Fatalf("after the revoke the upstream saw %d appends and %d commits", f.appends.Load(), f.commits.Load())
	}
	f.standing.mu.Lock()
	credentials := slices.Clone(f.standing.credentials)
	f.standing.mu.Unlock()
	if len(credentials) == 0 || credentials[0] != "live" {
		t.Fatalf("the standing decision named credentials %v, want live", credentials)
	}
}

// INF-A6: an input whose decision cannot be obtained sends nothing and reads
// unavailable; the session stays, and once the decision answers again the same
// input is accepted.
func TestALiveInputSendsNothingWithoutADecision(t *testing.T) {
	f := newLiveFixture(t, false)
	ctx := context.Background()
	a := f.p.StartLive(ctx, caller, liveRequest())
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatal(a)
	}
	pcm := make([]byte, 9600)
	f.standing.set("", true)
	if got := f.p.AppendLive(ctx, caller, a.Operation, 0, pcm); got.Outcome != wire.LiveInputOutcomeUnavailable {
		t.Fatalf("an append without a decision read %+v", got)
	}
	if f.appends.Load() != 0 {
		t.Fatal("an append without a decision reached the upstream session")
	}
	f.standing.set("", false)
	if got := f.p.AppendLive(ctx, caller, a.Operation, 0, pcm); got.Outcome != wire.LiveInputOutcomeAccepted {
		t.Fatalf("the append after the outage read %+v", got)
	}
}

// INF-A6: Recheck, which a composition calls on every committed rights change
// and the watchdog calls on its clock, ends a running operation whose rule a
// revoke refuses, with no input from its caller. An outage ends nothing.
func TestRecheckEndsARunningOperationItsRuleNoLongerPermits(t *testing.T) {
	f := newLiveFixture(t, false)
	ctx := context.Background()
	a := f.p.StartLive(ctx, caller, liveRequest())
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatal(a)
	}
	if got := f.p.AppendLive(ctx, caller, a.Operation, 0, make([]byte, 9600)); got.Outcome != wire.LiveInputOutcomeAccepted {
		t.Fatal(got)
	}
	f.standing.set("", true)
	f.p.Recheck(ctx)
	if op := f.p.visibleProfile(caller, a.Operation, router.ProfileLive); op == nil || op.stopped() != "" {
		t.Fatal("an unavailable decision ended the session")
	}
	f.standing.set("credential:not_permitted", false)
	f.p.Recheck(ctx)
	end, _ := liveEnd(t, f.p, a.Operation)
	if end.Outcome != wire.ReplyOutcomeCancelled || end.Reason != "credential:not_permitted" {
		t.Fatalf("revoked session ended %+v", end)
	}
}

// INF-A6: a running durable job is decided again before each poll. Once its
// rule is revoked it stops polling and fails with the refusal. Cancelling
// with refused credential headers also needs the private client (CRED-A7).
func TestARevokedJobStopsPollingAndCancelsItsUpstreamWork(t *testing.T) {
	for _, tc := range []struct {
		name, refusal string
		singleSend    bool
		recordCancel  bool
		cancels       int
	}{
		{name: "rights:denied", refusal: "rights:denied", recordCancel: true, cancels: 1},
		{name: "credential:not_permitted", refusal: "credential:not_permitted", singleSend: true, recordCancel: true, cancels: 1},
		{name: "credential with default client", refusal: "credential:not_permitted", recordCancel: true},
		{name: "credential without audit", refusal: "credential:not_permitted", singleSend: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &fakeDurableBackend{poll: durableJobStatus{State: durableJobRunning}}
			fixture := newDurableFixtureWithSingleSend(t, backend, tc.singleSend)
			var revoked atomic.Bool
			backend.pollHook = func() { revoked.Store(true) }
			fixture.provider.cfg.Standing = func(context.Context, Subject, string, string) (string, error) {
				if revoked.Load() {
					return tc.refusal, nil
				}
				return "", nil
			}
			// The cancel reuses the plan's headers once. Only a refused
			// credential use is that credential's cancel-time use, which the
			// runtime records in the credential audit (CRED-A7).
			var cancelled []string
			var cancelledMu sync.Mutex
			if tc.recordCancel {
				fixture.provider.cfg.CancelledWith = func(_ context.Context, s Subject, consumer, credential, target string) {
					cancelledMu.Lock()
					defer cancelledMu.Unlock()
					cancelled = append(cancelled, s.Program+" "+consumer+" "+credential+" "+target)
				}
			}
			provider, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "owner", fixture.execution)
			if err != nil {
				t.Fatal(err)
			}
			submission := durableSubmission(t, provider, "revoked-while-running", jobwire.ProfileVideo)
			if accepted, submitErr := provider.Bind("caller-scope").Submit(submission); submitErr != nil || accepted.Receipt == nil {
				t.Fatalf("submit %+v %v", accepted, submitErr)
			}
			stop := executeUntilCleanup(t, provider)
			defer stop()
			final := waitDurable(t, provider.BindOperations("caller-scope"), submission.Identity, true)
			if final.State != acceptance.WorkStateFailed || final.Failure == nil || final.Failure.Message != tc.refusal {
				t.Fatalf("final %+v", final)
			}
			backend.mu.Lock()
			defer backend.mu.Unlock()
			if backend.submits != 1 || backend.polls != 1 || backend.cancels != tc.cancels {
				t.Fatalf("submits %d polls %d cancels %d, want 1 1 %d", backend.submits, backend.polls, backend.cancels, tc.cancels)
			}
			cancelledMu.Lock()
			defer cancelledMu.Unlock()
			want := []string{}
			if tc.refusal == "credential:not_permitted" && tc.singleSend && tc.recordCancel {
				want = []string{caller.Program + " " + ImageContract + " replicate api.replicate.com"}
			}
			if !slices.Equal(cancelled, want) && !(len(cancelled) == 0 && len(want) == 0) {
				t.Fatalf("cancel-time credential use told %q, want %q", cancelled, want)
			}
		})
	}
}

type settlingRights struct{ waits *int }

func (settlingRights) Error() string { return "rights:unavailable" }
func (s settlingRights) AwaitRightsChange(ctx context.Context, _ bool, _ <-chan struct{}) bool {
	*s.waits++
	return ctx.Err() == nil
}

// Admission waits while Rights settles the host's binding, as after the
// admission launched the host, and admits the first turn once it settles.
func TestAdmissionWaitsForASettlingHostBinding(t *testing.T) {
	waits, calls := 0, 0
	p := &Provider{ctx: t.Context(), ops: map[string]*operation{}, cfg: Config{Standing: func(ctx context.Context, _ Subject, host, _ string) (string, error) {
		if _, observing := ctx.(interface{ ObserveRightsRecovery() }); !observing {
			t.Fatal("admission standing does not observe Rights recovery")
		}
		calls++
		if calls == 1 {
			return "", settlingRights{&waits}
		}
		return "", nil
	}}}
	host := &router.Host{Name: "modelhost", BindingID: "fixture-binding"}
	if _, outcome, reason := p.admitModel(t.Context(), host, "chat", "model", caller, "", nil); outcome != wire.StartOutcomeAccepted || waits != 1 || calls != 2 {
		t.Fatalf("outcome %v %q, waits %d, calls %d", outcome, reason, waits, calls)
	}
	// The wait ends when the caller stops listening for the reply.
	waits = 0
	p.cfg.Standing = func(ctx context.Context, _ Subject, _, _ string) (string, error) { return "", settlingRights{&waits} }
	past := WithReplyDeadline(t.Context(), time.Now())
	if _, outcome, reason := p.admitModel(past, host, "chat", "model", caller, "", nil); outcome != wire.StartOutcomeUnavailable || reason != "rights:unavailable" || waits != 1 {
		t.Fatalf("a caller past its reply deadline got %v %q after %d waits", outcome, reason, waits)
	}
	// The wait ends with the caller.
	ending, cancel := context.WithCancel(t.Context())
	p.cfg.Standing = func(ctx context.Context, _ Subject, _, _ string) (string, error) {
		cancel()
		return "", settlingRights{&waits}
	}
	if _, outcome, reason := p.admitModel(ending, host, "chat", "model", caller, "", nil); outcome != wire.StartOutcomeUnavailable || reason != "rights:unavailable" {
		t.Fatalf("a caller that ended while waiting got %v %q", outcome, reason)
	}
}
