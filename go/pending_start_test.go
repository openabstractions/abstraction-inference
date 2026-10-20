package inference

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

func TestPendingImageStartCannotBeObservedCancelledOrReused(t *testing.T) {
	engine := newHeldImageEngine()
	p := imageLeaf(t, engine, &leafClock{start: time.Now()}, nil)
	p.cfg.MaxOperations = 1
	entered, release := make(chan struct{}), make(chan struct{})
	type firstRequestKey struct{}
	var firstChecks atomic.Int32
	var denied atomic.Bool
	p.cfg.Standing = func(ctx context.Context, _ Subject, _, _ string) (string, error) {
		if ctx.Value(firstRequestKey{}) != nil && firstChecks.Add(1) == 2 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return "", nil
		}
		if denied.Load() {
			return "rights:denied", nil
		}
		return "", nil
	}
	ctx, cancel := context.WithCancel(designatedRuntimeCall())
	if deadline, ok := t.Deadline(); ok {
		var end context.CancelFunc
		ctx, end = context.WithDeadline(ctx, deadline)
		defer end()
	}
	defer cancel()
	request := imageEngineRequest()
	request.Model = testImageModel
	request.Extensions = map[string]string{JobExtension: "fixture-inert-job"}
	returned := make(chan wire.Admission, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		returned <- p.StartImage(context.WithValue(ctx, firstRequestKey{}, true), caller, request)
	}()
	defer func() {
		cancel()
		<-done
	}()
	select {
	case <-entered:
	case a := <-returned:
		t.Fatalf("image Start returned before the final standing decision: %+v", a)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	p.mu.Lock()
	var pending *operation
	for candidate := range p.pendingStarts {
		pending = candidate
	}
	count := len(p.pendingStarts)
	p.mu.Unlock()
	if count != 1 || pending.job != "fixture-inert-job" || p.active(caller) != 0 || !p.ActiveForModel(testImageModel) {
		t.Fatal("the image Start did not retain exactly one private reservation")
	}
	if page := p.ObserveImage(ctx, caller, pending.id, 0, 1, 4096, 0); page.Outcome != wire.PageOutcomeUnknown {
		t.Fatalf("Observe exposed a pending Start: %+v", page)
	}
	if cancellation := p.CancelImage(ctx, caller, pending.id); cancellation.Outcome != wire.CancelOutcomeUnknown {
		t.Fatalf("Cancel exposed a pending Start: %+v", cancellation)
	}
	if repeat := p.StartImage(ctx, caller, request); repeat.Outcome != wire.StartOutcomeExhausted || repeat.Operation != "" {
		t.Fatalf("the repeat received a pending operation instead of its own reservation result: %+v", repeat)
	}
	denied.Store(true)
	if err := p.RecheckChecked(ctx); err != nil {
		t.Fatal(err)
	}
	denied.Store(false)
	close(release)
	select {
	case a := <-returned:
		if a.Outcome != wire.StartOutcomeNotPermitted || a.Reason != "rights:denied" || a.Operation != "" {
			t.Fatalf("checked refusal: %+v", a)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if engine.runs.Load() != 0 || p.ActiveForModel(testImageModel) {
		t.Fatal("refused image Start ran or retained its model reservation")
	}
	a := p.StartImage(ctx, caller, request)
	if a.Outcome != wire.StartOutcomeAccepted || a.Operation == pending.id || a.Operation == "" {
		t.Fatalf("new Start after the refusal: %+v", a)
	}
	select {
	case <-engine.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if repeat := p.StartImage(ctx, caller, request); repeat.Operation != a.Operation || engine.runs.Load() != 1 {
		t.Fatalf("the repeat did not use the running image operation: %+v", repeat)
	}
}

// chat3ContextProbe observes the owned call's final context check or a
// duplicate's wait. It leaves the underlying cancellation behavior intact.
type chat3ContextProbe struct {
	context.Context
	onCheck, onWait func()
}

func (c chat3ContextProbe) Err() error {
	if c.onCheck != nil {
		c.onCheck()
	}
	return c.Context.Err()
}

func (c chat3ContextProbe) Done() <-chan struct{} {
	if c.onWait != nil {
		c.onWait()
	}
	return c.Context.Done()
}

func hasChat3Reservation(p *Provider, req wire.RequestV3) bool {
	h := p.chat3History
	h.mu.Lock()
	defer h.mu.Unlock()
	key := chat3HistoryKey{subject: caller, key: req.Identity.Key, attempt: req.Identity.Attempt}
	entry := h.open.entries[key]
	return entry != nil && entry.running && entry.until.IsZero()
}

func assertChat3StartCanRetry(t *testing.T, ctx context.Context, f *fixture, req wire.RequestV3) {
	t.Helper()
	p := f.provider
	p.mu.Lock()
	pending, reserved, visible := len(p.pendingStarts), p.pendingSubjects[caller], len(p.ops)
	p.mu.Unlock()
	h := p.chat3History
	h.mu.Lock()
	entries, bodyBytes := len(h.open.entries), h.open.bytes
	h.mu.Unlock()
	if pending != 0 || reserved != 0 || visible != 0 || entries != 0 || bodyBytes != 0 || len(f.up.posts()) != 0 {
		t.Fatalf("refused Start left %d pending, %d reserved, %d visible, %d history entries, %d history bytes or %d requests",
			pending, reserved, visible, entries, bodyBytes, len(f.up.posts()))
	}
	a := p.StartV3(ctx, caller, req)
	if a.Outcome != wire.ChatStartOutcomeAccepted || a.Request == "" {
		t.Fatalf("same-key Start after cleanup: %+v", a)
	}
	op := p.visible(caller, a.Request)
	if op == nil {
		t.Fatal("accepted retry did not promote an operation")
	}
	select {
	case <-op.finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if len(f.up.posts()) != 1 {
		t.Fatalf("same-key retry sent %d requests", len(f.up.posts()))
	}
}

func TestChat3PendingSameKeySharesRefusalAndCanRetry(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, ctx}})
	req := chat3HostedRequest(t, client)
	callerCtx, leave := context.WithCancel(ctx)
	duplicateCtx, stopDuplicate := context.WithCancel(ctx)
	var starts sync.WaitGroup
	defer func() {
		leave()
		stopDuplicate()
		starts.Wait()
	}()
	ownerReserved, duplicateWaiting := make(chan struct{}), make(chan struct{})
	var ownerOnce, duplicateOnce sync.Once
	ownerCtx := chat3ContextProbe{Context: callerCtx, onCheck: func() {
		if hasChat3Reservation(f.provider, req) {
			ownerOnce.Do(func() {
				close(ownerReserved)
				<-callerCtx.Done()
			})
		}
	}}
	duplicate := chat3ContextProbe{Context: duplicateCtx, onWait: func() {
		duplicateOnce.Do(func() { close(duplicateWaiting) })
	}}
	ownerReply, duplicateReply := make(chan wire.ChatAdmission, 1), make(chan wire.ChatAdmission, 1)
	starts.Go(func() { ownerReply <- f.provider.StartV3(ownerCtx, caller, req) })
	select {
	case <-ownerReserved:
	case reply := <-ownerReply:
		t.Fatalf("owner did not hold the reservation: %+v", reply)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	starts.Go(func() { duplicateReply <- f.provider.StartV3(duplicate, caller, req) })
	select {
	case <-duplicateWaiting:
	case reply := <-duplicateReply:
		t.Fatalf("duplicate did not await the held Start: %+v", reply)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	leave()
	for _, answer := range []<-chan wire.ChatAdmission{ownerReply, duplicateReply} {
		select {
		case reply := <-answer:
			if reply.Outcome != wire.ChatStartOutcomeUnavailable || reply.Reason != "caller" || reply.Request != "" {
				t.Fatalf("the held key did not return the owner's refusal: %+v", reply)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	assertChat3StartCanRetry(t, ctx, f, req)
}

func TestChat3ReservedKeyIsReleasedOnPanic(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, ctx}})
	req := chat3HostedRequest(t, client)
	const fixturePanic = "test context fault after chat history reservation"
	probe := chat3ContextProbe{Context: ctx, onCheck: func() {
		if hasChat3Reservation(f.provider, req) {
			panic(fixturePanic)
		}
	}}
	func() {
		defer func() {
			if got := recover(); got != fixturePanic {
				t.Fatalf("Start did not propagate the post-reservation fixture fault: %v", got)
			}
		}()
		f.provider.StartV3(probe, caller, req)
	}()
	assertChat3StartCanRetry(t, ctx, f, req)
}

func TestChat3StoppedStartPreservesFullHistoryEpoch(t *testing.T) {
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	type heldStartKey struct{}
	var p *Provider
	var markedChecks atomic.Int32
	var denied atomic.Bool
	f := setup(t, router.WireOpenAICompatible, func(config *Config) {
		config.RetainedDeltas = 1 // one accepted entry fills the open epoch
		config.Standing = func(call context.Context, _ Subject, _, _ string) (string, error) {
			if call.Value(heldStartKey{}) != nil && markedChecks.Add(1) == 2 {
				// The final check already read Allow. The checked pass seals
				// its refusal before the Start can commit its history.
				denied.Store(true)
				err := p.RecheckChecked(ctx)
				denied.Store(false)
				return "", err
			}
			if denied.Load() {
				return "rights:denied", nil
			}
			return "", nil
		}
	})
	p = f.provider
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{p, caller, ctx}})
	first := chat3HostedRequest(t, client)
	accept := func(request wire.RequestV3) wire.ChatAdmission {
		t.Helper()
		a := p.StartV3(ctx, caller, request)
		if a.Outcome != wire.ChatStartOutcomeAccepted || a.Request == "" {
			t.Fatalf("allowed Start: %+v", a)
		}
		op := p.visible(caller, a.Request)
		if op == nil {
			t.Fatal("allowed Start did not publish an operation")
		}
		select {
		case <-op.finished:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return a
	}
	original := accept(first)
	refused := first
	refused.Identity.Key = "fixture-refused-at-capacity"
	a := p.StartV3(context.WithValue(ctx, heldStartKey{}, true), caller, refused)
	if a.Outcome != wire.ChatStartOutcomeNotPermitted || a.Reason != "rights:denied" || a.Request != "" {
		t.Fatalf("checked refusal: %+v", a)
	}
	epoch := first.Identity.HistoryEpoch
	if p.chat3History.window().HistoryEpoch != epoch || len(f.up.posts()) != 1 {
		t.Fatal("the refused Start changed the open epoch or sent a request")
	}
	assertReplay := func() {
		t.Helper()
		if a := p.StartV3(ctx, caller, first); a.Outcome != wire.ChatStartOutcomeAccepted || a.Request != original.Request {
			t.Fatalf("retained accepted Start: %+v", a)
		}
	}
	assertReplay()
	if a := p.StartV3(ctx, caller, refused); a.Outcome != wire.ChatStartOutcomeUnknown || a.Request != "" {
		t.Fatalf("allowed retry must fence a full epoch: %+v", a)
	}
	opened := p.chat3History.window().HistoryEpoch
	if opened == "" || opened == epoch {
		t.Fatal("capacity did not open a fresh epoch")
	}
	refused.Identity.HistoryEpoch = opened
	assertReplay()
	closed := refused
	closed.Identity.HistoryEpoch = epoch
	if a := p.StartV3(ctx, caller, closed); a.Outcome != wire.ChatStartOutcomeUnknown || a.Request != "" || len(f.up.posts()) != 1 {
		t.Fatalf("closed epoch started new work: %+v", a)
	}
	if a := accept(refused); a.Request == original.Request || len(f.up.posts()) != 2 {
		t.Fatalf("fresh epoch did not send exactly one new request: %+v", a)
	}
}

func TestChat3FullHistorySettlesCallerDepartureAndClose(t *testing.T) {
	for _, reason := range []string{"caller", "provider:closed"} {
		t.Run(reason, func(t *testing.T) {
			ctx := t.Context()
			if deadline, ok := t.Deadline(); ok {
				var end context.CancelFunc
				ctx, end = context.WithDeadline(ctx, deadline)
				defer end()
			}
			type pendingCallKey struct{}
			var checks atomic.Int32
			f := setup(t, router.WireOpenAICompatible, func(config *Config) {
				config.RetainedDeltas = 1
				config.Standing = func(call context.Context, _ Subject, _, _ string) (string, error) {
					if call.Value(pendingCallKey{}) != nil {
						checks.Add(1)
					}
					return "", nil
				}
			})
			p := f.provider
			client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{p, caller, ctx}})
			req := chat3HostedRequest(t, client)
			original := p.StartV3(ctx, caller, req)
			if original.Outcome != wire.ChatStartOutcomeAccepted || original.Request == "" {
				t.Fatalf("allowed Start: %+v", original)
			}
			op := p.visible(caller, original.Request)
			if op == nil {
				t.Fatal("allowed Start did not publish an operation")
			}
			select {
			case <-op.finished:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			first := req
			req.Identity.Key = "fixture-settlement-at-capacity"
			call, cancel := context.WithCancel(context.WithValue(ctx, pendingCallKey{}, true))
			defer cancel()
			var interrupted atomic.Bool
			probe := chat3ContextProbe{Context: call, onWait: func() {
				if checks.Load() != 2 || !interrupted.CompareAndSwap(false, true) {
					return
				}
				if reason == "caller" {
					cancel()
				} else if err := p.Close(); err != nil {
					t.Fatal(err)
				}
			}}
			a := p.StartV3(probe, caller, req)
			if !interrupted.Load() || a.Outcome != wire.ChatStartOutcomeUnavailable || a.Reason != reason || a.Request != "" {
				t.Fatalf("full history settlement: interrupted %v, reply %+v", interrupted.Load(), a)
			}
			p.mu.Lock()
			pending, reserved := len(p.pendingStarts), p.pendingSubjects[caller]
			p.mu.Unlock()
			if pending != 0 || reserved != 0 || p.chat3History.window().HistoryEpoch != first.Identity.HistoryEpoch || len(f.up.posts()) != 1 {
				t.Fatal("interrupted Start left pending state, rotated history or sent a request")
			}
			if replay := p.StartV3(ctx, caller, first); replay.Outcome != wire.ChatStartOutcomeAccepted || replay.Request != original.Request {
				t.Fatalf("retained replay after settlement: %+v", replay)
			}
		})
	}
}

func TestRecheckKeepsEachPendingStartsBoundPeer(t *testing.T) {
	// Use distinct values at the private decision seam. This fixture has no
	// verified native peers and performs no transport or policy effects.
	allowedPeer, refusedPeer := &identity.Peer{}, &identity.Peer{}
	callCounts := map[*identity.Peer]int{}
	p := &Provider{cfg: Config{Standing: func(ctx context.Context, _ Subject, _, _ string) (string, error) {
		peer := PeerFromContext(ctx)
		callCounts[peer]++
		if peer == refusedPeer {
			return "rights:denied", nil
		}
		return "", nil
	}}}
	host := &router.Host{Name: "same-host"}
	running := newOperation("running", caller, host, "model", "", 1, time.Now())
	pending := newOperation("pending", caller, host, "model", "", 1, time.Now())
	running.cancel, pending.cancel = func() {}, func() {}
	p.bindOperation(WithPeer(t.Context(), allowedPeer), running)
	p.bindOperation(WithPeer(t.Context(), refusedPeer), pending)
	p.ops = map[string]*operation{running.id: running}
	p.pendingStarts = map[*operation]struct{}{pending: {}}
	if err := p.RecheckChecked(t.Context()); err != nil {
		t.Fatal(err)
	}
	if callCounts[allowedPeer] != 1 || callCounts[refusedPeer] != 1 || running.stopped() != "" || pending.stopped() != "rights:denied" {
		t.Fatal("the two operations shared a decision between distinct peer observations")
	}
}

func TestPendingStartCleansUpAfterStandingPanic(t *testing.T) {
	var checks atomic.Int32
	var headers map[string]string
	type panickingRequestKey struct{}
	const panicValue = "fixture standing fault"
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		apply := cfg.Apply
		cfg.Apply = func(ctx context.Context, subject Subject, consumer, credential, target string) (map[string]string, string) {
			values, outcome := apply(ctx, subject, consumer, credential, target)
			if ctx.Value(panickingRequestKey{}) != nil {
				headers = values
			}
			return values, outcome
		}
		cfg.Standing = func(ctx context.Context, _ Subject, _, _ string) (string, error) {
			if ctx.Value(panickingRequestKey{}) != nil && checks.Add(1) == 2 {
				panic(panicValue)
			}
			return "", nil
		}
	})
	request := hostedRequest("openrouter")
	func() {
		defer func() {
			if got := recover(); got != panicValue {
				t.Fatalf("Start did not propagate the fixture fault: %v", got)
			}
		}()
		f.provider.Start(context.WithValue(t.Context(), panickingRequestKey{}, true), caller, request)
	}()
	f.provider.mu.Lock()
	pending, reserved := len(f.provider.pendingStarts), f.provider.pendingSubjects[caller]
	f.provider.mu.Unlock()
	if headers == nil || len(headers) != 0 || pending != 0 || reserved != 0 || f.provider.ActiveForModel(request.Model) || len(f.up.posts()) != 0 {
		t.Fatal("a faulting Start retained admission state or sent upstream work")
	}
	a := f.provider.Start(t.Context(), caller, request)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("new Start after the fault: %+v", a)
	}
	_, reply, _ := drain(t, f.provider, caller, a.Operation)
	if reply.Outcome != wire.ReplyOutcomeCompleted || len(f.up.posts()) != 1 {
		t.Fatalf("allowed Start outcome %s, requests %d", reply.Outcome, len(f.up.posts()))
	}
}
