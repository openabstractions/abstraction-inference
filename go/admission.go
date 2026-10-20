package inference

import (
	"context"
	"time"

	"github.com/openabstractions/abstraction-identity/remote"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
	watch "github.com/openabstractions/abstraction-watch/go"
)

type admissionProfileKey struct{}

// AdmissionProfile is the profile of the request an Admitter is asked about
// (INF-A5): chat, embed, transcription, speech, image or live. A hook checks
// it against what its server declares for the model (ROUTE-D9). It is ""
// outside an admission.
func AdmissionProfile(ctx context.Context) string {
	profile, _ := ctx.Value(admissionProfileKey{}).(string)
	return profile
}

// WithAdmissionProfile marks ctx with the profile an Admitter is asked about.
// The provider sets it on every admission; a test of a hook sets it itself.
func WithAdmissionProfile(ctx context.Context, profile string) context.Context {
	return context.WithValue(ctx, admissionProfileKey{}, profile)
}

// admitModel holds model activity across the provider's potentially
// side-effecting admission hook and operation registration. Call only after
// request, authority, content, budget and credential preflights have passed.
// profile is the request's, which the hook reads by AdmissionProfile. The
// typed outcome preserves authority refusal separately from a provider hook's
// existing refusal-word mapping.
func (p *Provider) admitModel(ctx context.Context, host *router.Host, profile, model string, authority Subject, credential string, op *operation) (_ *modelActivity, outcome wire.StartOutcome, reason string) {
	if ctx.Err() != nil {
		return nil, wire.StartOutcomeUnavailable, "caller"
	}
	if p.ctx.Err() != nil {
		return nil, wire.StartOutcomeUnavailable, "provider:closed"
	}
	// Earlier preflights may wait for permission. Re-read complete and the
	// applied credential quietly before the provider's side-effecting hook.
	// Reservation accounting still uses subject; Embed intentionally has none.
	if host.Wire == router.WireRemote {
		credential = ""
	}
	if refusal, err := p.standingAwaited(ctx, authority, host, credential); err != nil {
		return nil, wire.StartOutcomeUnavailable, "rights:unavailable"
	} else if refusal != "" {
		return nil, wire.StartOutcomeNotPermitted, refusal
	}
	if p.cfg.Admit == nil && op == nil {
		return nil, wire.StartOutcomeAccepted, ""
	}
	var subject *Subject
	if op != nil {
		subject = &op.subject
	}
	activity, reserveReason := p.reserveModelActivity(model, subject)
	if activity == nil {
		if reserveReason == "capacity" {
			return nil, wire.StartOutcomeExhausted, reserveReason
		}
		return nil, wire.StartOutcomeUnavailable, reserveReason
	}
	admitted := false
	defer func() {
		if !admitted {
			if refusal := p.releasePendingStart(op, activity); refusal != "" {
				outcome, reason = wire.StartOutcomeNotPermitted, refusal
			}
		}
	}()
	if ctx.Err() != nil {
		return nil, wire.StartOutcomeUnavailable, "caller"
	}
	if p.ctx.Err() != nil {
		return nil, wire.StartOutcomeUnavailable, "provider:closed"
	}
	if reason, ok := p.admitHost(ctx, host, profile, model); !ok {
		return nil, admitStartOutcome(reason), reason
	}
	if ctx.Err() != nil {
		return nil, wire.StartOutcomeUnavailable, "caller"
	}
	if p.ctx.Err() != nil {
		return nil, wire.StartOutcomeUnavailable, "provider:closed"
	}
	// The operation's authority and cancel function are sealed before the
	// final decision. A committed edit now sees it in this set or in p.ops.
	if op != nil {
		p.mu.Lock()
		p.pendingStarts[op] = struct{}{}
		p.mu.Unlock()
		p.wakeWatch()
	}
	if refusal, err := p.standingAwaited(ctx, authority, host, credential); err != nil {
		return nil, wire.StartOutcomeUnavailable, "rights:unavailable"
	} else if refusal != "" {
		return nil, wire.StartOutcomeNotPermitted, refusal
	}
	admitted = true
	return activity, wire.StartOutcomeAccepted, ""
}

// admitHost asks the provider's admission hook (INF-A5) about work for model
// on host under profile; a hook with no objection, or none, admits it. The
// hook is where a host's provider gets ready for work, a declared native
// provider's on-demand start among it (facade FAC-R8), so every path that
// sends work to a host asks here first: each Start through admitModel, and
// the job executor before any call reaches a job's host (INF-G5).
func (p *Provider) admitHost(ctx context.Context, host *router.Host, profile, model string) (string, bool) {
	if FreeCapacityAdmission(ctx) && host.Wire != router.WireNative && host.Wire != router.WireRemote && !p.supportsFreeCapacity() {
		return "guarantee:free-capacity", false
	}
	if p.cfg.Admit == nil {
		return "", true
	}
	ctx, cancel := withinReply(ctx)
	defer cancel()
	return p.cfg.Admit(WithAdmissionProfile(ctx, profile), host, model)
}

// withinReply bounds ctx by the caller's reply deadline less
// admitReplyMargin, so an admission wait answers while the caller listens.
func withinReply(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if reply, set := ctx.Value(replyDeadlineKey{}).(time.Time); set && (!ok || reply.Before(deadline)) {
		deadline, ok = reply, true
	}
	if !ok {
		return ctx, func() {}
	}
	if time.Until(deadline) > admitReplyMargin {
		deadline = deadline.Add(-admitReplyMargin)
	}
	return context.WithDeadline(ctx, deadline)
}

// StartFailedPrefix begins an admission or routing reason word for a
// provider that stopped after failed starts: start_failed:<name>. It is a
// definite refusal; a job that reads it fails at once, and a later request
// reads it from the router until the provider starts again.
const StartFailedPrefix = "start_failed:"

type replyDeadlineKey struct{}

// WithReplyDeadline names when the caller stops listening for this call's
// answer, where the call's own context lives longer: the frame's timeout_ms
// (abstraction-ipc IPC-A1), or the default client budget for a frame that
// carries none. Admission hooks answer by this deadline less
// admitReplyMargin (R28: a launch wait ran to the connection budget, the
// client had hung up, and the client read the definite activating refusal as
// a lost call).
func WithReplyDeadline(ctx context.Context, deadline time.Time) context.Context {
	return context.WithValue(ctx, replyDeadlineKey{}, deadline)
}

// admitReplyMargin is the part of a caller's deadline an admission hook leaves
// for its answer to reach the caller. A hook that waits for a launch until the
// caller's own deadline answers when the caller has already hung up, and a
// definite refusal such as unavailable activating:<name> then reads as a lost
// call. A deadline closer than the margin is left to the hook unchanged.
const admitReplyMargin = 1500 * time.Millisecond

func (p *Provider) bindOperation(ctx context.Context, op *operation) {
	if routeOf(ctx).name == RouteRemote || remote.ValidSubjectProgram(op.subject.Program) {
		op.remoteValues = context.WithoutCancel(ctx)
	} else {
		op.peer = PeerFromContext(ctx)
	}
	if binding, pinned := ctx.Value(executionBindingKey{}).(ExecutionBinding); pinned {
		op.bindingID = binding.BindingID
	}
}

// startAdmission owns an unaccepted Start's reservation, context and headers.
// A successful transfer hands off the context and headers to the run.
type startAdmission struct {
	op       *operation
	activity *modelActivity
	headers  map[string]string
	accepted bool
}

func (p *Provider) prepareStart(ctx context.Context, start *startAdmission, op *operation) context.Context {
	p.bindOperation(ctx, op)
	runCtx, cancel := context.WithCancel(p.ctx)
	op.cancel = cancel
	start.op = op
	return runCtx
}

func (p *Provider) admitStart(ctx context.Context, start *startAdmission) (wire.StartOutcome, string) {
	op := start.op
	activity, outcome, reason := p.admitModel(ctx, op.host, op.profile, op.model, op.subject, op.credential, op)
	start.activity = activity
	return outcome, reason
}

func (p *Provider) releaseStart(start *startAdmission) {
	if start.accepted {
		return
	}
	if start.activity != nil {
		p.releasePendingStart(start.op, start.activity)
	}
	if start.op != nil {
		start.op.cancel()
	}
	clear(start.headers)
}

// releasePendingStart withdraws a Start and its reservation. An already
// recorded pass refusal controls the reply even when the last check failed.
func (p *Provider) releasePendingStart(op *operation, activity *modelActivity) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var refusal string
	if op != nil {
		op.mu.Lock()
		defer op.mu.Unlock()
		refusal = op.stopReason
		delete(p.pendingStarts, op)
		op.pendingChat = nil
	}
	p.releaseModelActivityLocked(activity)
	return refusal
}

// pendingStartOutcomeLocked checks the original caller and the pass's sealed
// refusal. The caller holds p.mu followed by op.mu.
func (p *Provider) pendingStartOutcomeLocked(ctx context.Context, op *operation) (wire.StartOutcome, string) {
	if op.stopReason != "" {
		return wire.StartOutcomeNotPermitted, op.stopReason
	}
	if outcome, reason := p.currentStartOutcome(ctx); outcome != wire.StartOutcomeAccepted {
		return outcome, reason
	}
	if _, pending := p.pendingStarts[op]; !pending {
		return wire.StartOutcomeUnavailable, "rights:unavailable"
	}
	return wire.StartOutcomeAccepted, ""
}

func (p *Provider) currentStartOutcome(ctx context.Context) (wire.StartOutcome, string) {
	if ctx.Err() != nil {
		return wire.StartOutcomeUnavailable, "caller"
	}
	if p.ctx.Err() != nil {
		return wire.StartOutcomeUnavailable, "provider:closed"
	}
	return wire.StartOutcomeAccepted, ""
}

// admitOperationWithActivity transfers both the standing entry and model
// reservation into the operation map with no gap. The run is then joinable.
func (p *Provider) admitOperationWithActivity(ctx context.Context, op *operation, activity *modelActivity) (wire.StartOutcome, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	op.mu.Lock()
	defer op.mu.Unlock()
	if outcome, reason := p.pendingStartOutcomeLocked(ctx, op); outcome != wire.StartOutcomeAccepted {
		return outcome, reason
	}
	active := 0
	for _, existing := range p.ops {
		if existing != op && existing.subject == op.subject && existing.usesStartCapacity() {
			active++
		}
	}
	if active >= p.cfg.MaxOperations {
		return wire.StartOutcomeExhausted, "capacity"
	}
	// The caller can observe only after admission returns its operation ID.
	// Preserve started for wall metrics while arming idle at registration.
	if p.observe == nil {
		p.observe = watch.NewGate(watch.DefaultWaiters)
	}
	op.observe = p.observe
	op.lastObserve = p.cfg.Now()
	if outcome, reason := p.currentStartOutcome(ctx); outcome != wire.StartOutcomeAccepted {
		return outcome, reason
	}
	delete(p.pendingStarts, op)
	op.pendingChat = nil
	p.releaseModelActivityLocked(activity)
	if op.authorizing {
		op.authorizing = false
		op.chat3.windowCaller = nil
	} else {
		p.ops[op.id] = op
		p.runs.Add(1)
		p.wakeWatch()
	}
	return wire.StartOutcomeAccepted, ""
}

// finishDuplicateStart resolves an already-known chat@3 result without a run.
// A pass's refusal of this pending Start still controls its own reply.
func (p *Provider) finishDuplicateStart(ctx context.Context, start *startAdmission) (wire.StartOutcome, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	start.op.mu.Lock()
	defer start.op.mu.Unlock()
	outcome, reason := p.chatIdentityAdmissionLocked(ctx, start.op)
	p.finishChat3StartLocked(start)
	return outcome, reason
}

// finishChat3Rotation settles only the no-start capacity result. A stale plan
// leaves the pending Start for ordinary history admission to evaluate again.
func (p *Provider) finishChat3Rotation(ctx context.Context, start *startAdmission, plan *chat3Rotation, next *chat3Epoch) (bool, wire.StartOutcome, string) {
	callerDone := ctx.Done()
	p.mu.Lock()
	defer p.mu.Unlock()
	start.op.mu.Lock()
	defer start.op.mu.Unlock()
	if outcome, reason := p.chatIdentityAdmissionLocked(ctx, start.op); outcome != wire.StartOutcomeAccepted {
		p.finishChat3StartLocked(start)
		return true, outcome, reason
	}
	h := p.chat3History
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.canRotateLocked(plan) {
		return false, wire.StartOutcomeAccepted, ""
	}
	// Close and a pass's stop serialize through the held locks. Check the
	// caller again immediately before rotation without calling into its context.
	select {
	case <-callerDone:
		p.finishChat3StartLocked(start)
		return true, wire.StartOutcomeUnavailable, "caller"
	default:
	}
	h.rotateLocked(next)
	p.finishChat3StartLocked(start)
	return true, wire.StartOutcomeAccepted, ""
}

func (p *Provider) chatIdentityAdmissionLocked(ctx context.Context, op *operation) (wire.StartOutcome, string) {
	if op.authorizing {
		return p.currentStartOutcome(ctx)
	}
	return p.pendingStartOutcomeLocked(ctx, op)
}

// finishChat3StartLocked withdraws this pending Start under p.mu and op.mu.
func (p *Provider) finishChat3StartLocked(start *startAdmission) {
	delete(p.pendingStarts, start.op)
	p.releaseModelActivityLocked(start.activity)
	start.activity = nil
}
