package inference

import (
	"context"
	"fmt"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	rights "github.com/openabstractions/abstraction-rights/go/abstraction/rights/api"
	"github.com/openabstractions/abstraction-rights/go/service/enforce"
	watch "github.com/openabstractions/abstraction-watch/go"
)

type chatRightsDecisionContext struct{ context.Context }

func (chatRightsDecisionContext) ObserveRightsRecovery() {}

type chatRightsCallerContext struct {
	chatRightsDecisionContext
	callerCurrent func() bool
	capture       *chatPermissionCapture
}

func (c chatRightsCallerContext) ChatDecisionCallerCurrent() bool {
	if c.callerCurrent != nil {
		return c.callerCurrent()
	}
	return c.capture != nil && c.capture.current()
}

type chatRightsUnavailable interface {
	error
	AwaitRightsChange(context.Context, bool, <-chan struct{}) bool
}

type chatOperationCaller struct {
	read               func() *identity.Peer
	commit             func(*identity.Peer, func()) bool
	generationCurrent  func(*identity.Peer) bool
	retain             func(*identity.Peer) (*identity.Binding, error)
	matchesObservation func(context.Context) bool
	done               <-chan struct{}
}

type authorizingDispatch struct {
	ctx           context.Context
	peer          *identity.Peer
	images        map[string][]byte
	callerRenewed bool
	callerChanged <-chan struct{}
	callerWaiting bool
}

// acceptAuthorizingChat owns a single chat identity before waiting for Rights
// or the selected runtime's activation.
// The operation can be observed and canceled without owning a model slot or
// carrying the Start context into work that outlives that exchange.
func (p *Provider) acceptAuthorizingChat(ctx, runCtx context.Context, start *startAdmission, req wire.Request, wait chatRightsUnavailable, adapter adapter, frame *listen.FramedCall) wire.Admission {
	op, state := start.op, start.op.chat3
	caller := state.operationCaller
	state.operationCaller = chatOperationCaller{}
	var windowPeer *identity.Peer
	if frame == nil {
		windowPeer, _ = p.checkedAuthorizingPeer(ctx, op, caller)
		if windowPeer == nil {
			return refusal(wire.StartOutcomeForbidden, "binding:unavailable")
		}
	}
	encoded, err := wire.ToJSON(req)
	if err != nil {
		return refusal(wire.StartOutcomeInvalid, "request")
	}
	ownedRequest, err := wire.DecodeRequest(encoded)
	if err != nil {
		return refusal(wire.StartOutcomeInvalid, "request")
	}
	encoded, err = wire.ToJSON(state.request)
	if err != nil {
		return refusal(wire.StartOutcomeInvalid, "request")
	}
	ownedChat, err := wire.DecodeRequestV4(encoded)
	if err != nil {
		return refusal(wire.StartOutcomeInvalid, "request")
	}
	state.request = *ownedChat
	op.authorizing = true
	if owner, outcome, reason := p.commitChat3(ctx, start, state); !owner {
		if outcome != wire.StartOutcomeAccepted {
			state.admission = nil
			return refusal(outcome, reason)
		}
		return refusal(wire.StartOutcomeUnavailable, "history:resolved")
	}
	var callerChanged <-chan struct{}
	if frame != nil {
		evidence, err := captureNativeChatEvidence(frame, op.subject)
		if err != nil {
			return refusal(wire.StartOutcomeUnavailable, "binding:unavailable")
		}
		native := newNativeChatCaller(evidence, op.subject, func() { op.stop("cancel") })
		state.nativeCaller = native
		_, callerChanged = native.read(p.cfg.Now)
		defer func() {
			if !start.accepted {
				native.close()
			}
		}()
	} else if caller.generationCurrent != nil && caller.matchesObservation != nil {
		window, err := newWindowChatCaller(caller, windowPeer)
		if err != nil {
			return refusal(wire.StartOutcomeUnavailable, "binding:unavailable")
		}
		state.windowCaller = window
		defer func() {
			if !start.accepted {
				window.close()
			}
		}()
	}
	admission := wire.Admission{Outcome: wire.StartOutcomeAccepted, Operation: op.id, Host: op.host.Name, Model: op.model}
	p.bounds(&admission)
	a := wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: op.id, Server: op.host.Name, Model: op.model,
		RetentionMs: admission.RetentionMs, IdleMs: admission.IdleMs, RetainedDeltas: admission.RetainedDeltas}
	selection := op.selection
	if selection.reason != 0 {
		a.PreferredModel, a.SelectionReason = selection.preferred, &selection.reason
	} else {
		explicit := wire.SelectionReasonExplicitModel
		a.PreferredModel, a.SelectionReason = state.request.Target.Model, &explicit
	}
	outcome, reason := p.publishAuthorizingChat(ctx, op, wait != nil)
	if outcome != wire.StartOutcomeAccepted {
		return refusal(outcome, reason)
	}
	p.chat3History.complete(state.history, a, p.cfg.Now())
	state.admission, state.accepted, start.accepted = &a, true, true
	op.releaseRequest = keepRequest(ctx)
	go p.runAuthorizingChat(runCtx, op, *ownedRequest, wait, adapter, caller, callerChanged)
	return admission
}

func (p *Provider) publishAuthorizingChat(ctx context.Context, op *operation, waitingRights bool) (wire.StartOutcome, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if outcome, reason := p.currentStartOutcome(ctx); outcome != wire.StartOutcomeAccepted {
		return outcome, reason
	}
	if p.observe == nil {
		p.observe = watch.NewGate(watch.DefaultWaiters)
	}
	op.observe = p.observe
	if waitingRights {
		op.chatWaiting(wire.ChatProgressPhaseAuthorizing)
	}
	p.ops[op.id] = op
	p.runs.Add(1)
	p.wakeWatch()
	return wire.StartOutcomeAccepted, ""
}

func (p *Provider) runAuthorizingChat(ctx context.Context, op *operation, req wire.Request, wait chatRightsUnavailable, adapter adapter, caller chatOperationCaller, callerChanged <-chan struct{}) {
	start := startAdmission{op: op}
	dispatched := false
	end := wire.Reply{Outcome: wire.ReplyOutcomeUnavailable, Reason: "rights:unavailable", StopReason: wire.StopReasonNoStop}
	defer func() {
		if !dispatched {
			if op.chat3.nativeCaller != nil {
				op.chat3.nativeCaller.close()
			}
			p.finishAuthorizingChat(&start, end)
		}
	}()
	if window := op.chat3.windowCaller; window != nil {
		defer window.close()
	}
	ctx = WithRoute(ctx, op.route.name, op.route.rung)
	activation := op.chat3.activation
	first := true
	for {
		if wait != nil {
			op.chatWaiting(wire.ChatProgressPhaseAuthorizing)
			if !wait.AwaitRightsChange(ctx, first, callerChanged) {
				return
			}
		}
		first = false
		peer, changed := p.checkedAuthorizingPeer(ctx, op, caller)
		callerChanged = changed
		if peer == nil {
			if callerChanged != nil {
				op.chatWaiting(wire.ChatProgressPhaseAuthorizing)
				if !awaitChatCaller(ctx, callerChanged) {
					return
				}
				wait = nil
				continue
			}
			end.Reason = "binding:unavailable"
			return
		}
		questions := &Asked{}
		callerCurrent := func() bool {
			fresh, _ := p.checkedAuthorizingPeer(ctx, op, caller)
			return fresh == peer
		}
		capture := op.captureChatPermission(peer)
		word, err := p.decideSelectedHostForStart(WithAsked(WithPeer(ctx, peer), questions), op.subject, op.host, true, nil,
			&chatRightsCallerContext{callerCurrent: callerCurrent, capture: capture})
		if capture != nil && capture.stale.Load() {
			if !op.waitAfterStaleChatPermission(ctx, peer, callerChanged) {
				return
			}
			wait = nil
			continue
		}
		if recovery, available := err.(chatRightsUnavailable); available {
			wait = recovery
			continue
		}
		if err != nil || ctx.Err() != nil {
			if err != nil {
				p.report(err)
			} else {
				p.report(fmt.Errorf("inference: chat on host %s ended rights:unavailable: caller ended (%w)", op.host.Name, ctx.Err()))
			}
			return
		}
		if !callerCurrent() {
			wait = nil
			continue
		}
		decision, _ := rights.ParseDecisionOutcome(word)
		if decision == rights.DecisionOutcomePermitted {
			if activation != nil {
				launchCtx := context.WithValue(ctx, executionProgressKey{}, func(phase string) {
					if phase == string(wire.ChatProgressPhaseActivating) {
						op.chatWaiting(wire.ChatProgressPhaseActivating)
					}
				})
				if err := activation.wait(launchCtx); err != nil {
					end.Reason = chatActivationReason(err)
					return
				}
				// Launch readiness carries no caller authority. Read it again
				// through the same operation before reading any input.
				activation, wait, first = nil, nil, true
				continue
			}
			break
		}
		if enforce.Evaluated(decision) {
			if !p.commitAuthorizingResult(ctx, op, caller, peer, func() {
				end.Outcome, end.Reason = wire.ReplyOutcomeRefused, "rights:"+word
				p.setAuthorizingRefusal(op, end.Reason, questions.IDs())
			}) {
				wait = nil
				continue
			}
		} else {
			p.report(fmt.Errorf("inference: chat on host %s ended rights:unavailable: decision %q", op.host.Name, word))
		}
		return
	}
	admitted := false
	newOutage := true
	for {
		ready, outcome, reason, recovery := p.prepareAuthorizingDispatch(ctx, &start, req, caller, &admitted)
		if recovery == nil && !ready.callerRenewed && !ready.callerWaiting {
			if outcome == wire.StartOutcomeAccepted {
				dispatched = true
				p.run(ready.ctx, op, adapter, req, ready.images, nil)
				return
			}
			finish := func() {
				setAuthorizingEnd(&end, outcome, reason)
				if op.chat3.activation != nil && outcome == wire.StartOutcomeNotPermitted {
					p.setAuthorizingRefusal(op, reason, nil)
				}
			}
			if ready.peer == nil {
				finish()
				return
			}
			var capture *chatPermissionCapture
			if reason == chatImageReadForbidden {
				capture = op.captureChatPermission(ready.peer)
				if capture != nil {
					fresh, _ := p.checkedAuthorizingPeer(ctx, op, caller)
					if fresh != ready.peer {
						if !op.waitAfterStaleChatPermission(ctx, ready.peer, ready.callerChanged) {
							return
						}
						continue
					}
					p.askInput(chatRightsCallerContext{chatRightsDecisionContext: chatRightsDecisionContext{ready.ctx}, capture: capture}, op.subject, InputImage)
					if capture.stale.Load() {
						if !op.waitAfterStaleChatPermission(ctx, ready.peer, ready.callerChanged) {
							return
						}
						continue
					}
				}
			}
			if p.commitAuthorizingResult(ctx, op, caller, ready.peer, finish) {
				if reason == chatImageReadForbidden && capture == nil {
					fresh, _ := p.checkedAuthorizingPeer(ctx, op, caller)
					if fresh == ready.peer {
						p.askInput(ready.ctx, op.subject, InputImage)
					}
				}
				return
			}
			ready.callerRenewed = true
		}
		if start.activity != nil {
			stop := p.releasePendingStart(op, start.activity)
			start.activity = nil
			if stop != "" {
				return
			}
		}
		if ready.callerRenewed {
			continue
		}
		if ready.callerWaiting {
			op.chatWaiting(wire.ChatProgressPhaseAuthorizing)
			if !awaitChatCaller(ctx, ready.callerChanged) {
				return
			}
			continue
		}
		op.chatWaiting(wire.ChatProgressPhaseAuthorizing)
		if !recovery.AwaitRightsChange(ctx, newOutage, ready.callerChanged) {
			return
		}
		newOutage = false
	}
}

func awaitChatCaller(ctx context.Context, changed <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-changed:
		return ctx.Err() == nil
	}
}

func (p *Provider) prepareAuthorizingDispatch(ctx context.Context, start *startAdmission, req wire.Request, caller chatOperationCaller, admitted *bool) (authorizingDispatch, wire.StartOutcome, string, chatRightsUnavailable) {
	op := start.op
	peer, callerChanged := p.checkedAuthorizingPeer(ctx, op, caller)
	if peer == nil {
		return authorizingDispatch{callerChanged: callerChanged, callerWaiting: callerChanged != nil}, wire.StartOutcomeUnavailable, "binding:unavailable", nil
	}
	ctx = WithPeer(ctx, peer)
	outcome, reason, wait := p.authorizingStanding(ctx, op)
	observed, current := p.afterAuthorizingRead(ctx, op, caller, peer)
	if !current {
		return observed, wire.StartOutcomeUnavailable, "binding:unavailable", nil
	}
	if outcome != wire.StartOutcomeAccepted {
		return observed, outcome, reason, wait
	}
	activity, reason := p.reserveModelActivity(op.model, &op.subject)
	if activity == nil {
		if reason == "capacity" {
			return authorizingDispatch{}, wire.StartOutcomeExhausted, reason, nil
		}
		return authorizingDispatch{}, wire.StartOutcomeUnavailable, reason, nil
	}
	start.activity = activity
	// Content is authorized for this attempt and the current caller proof.
	// An interrupted attempt returns without its resolved image bytes.
	if op.chat3 != nil && op.chat3.stored != nil {
		op.chat3.stored.hold = op.nameInputs
	}
	inputs, outcome, reason := op.chat3.checkStored(ctx, req)
	if op.chat3 != nil && op.chat3.stored != nil {
		// The lists name content the start named only by list.
		op.nameInputs(append(imagePartDigests(inputs), op.chat3.stored.texts...))
		op.chat3.stored.endHold()
	}
	if reason == "" {
		op.checkedInputs()
	}
	var images map[string][]byte
	if reason == "" {
		var release func()
		images, release, outcome, reason = p.prepareChatImages(ctx, op.subject, inputs, op.host, p.modelCapabilities(op.host, op.model), true, op.chat3.stored)
		// The operation is running: its end drops the pictures.
		op.holdRequest(release)
	}
	observed, current = p.afterAuthorizingRead(ctx, op, caller, peer)
	if !current {
		return observed, wire.StartOutcomeUnavailable, "binding:unavailable", nil
	}
	if reason != "" {
		return observed, outcome, reason, nil
	}
	if outcome, reason := p.currentStartOutcome(ctx); outcome != wire.StartOutcomeAccepted {
		return authorizingDispatch{}, outcome, reason, nil
	}
	if !*admitted && op.chat3.activation == nil {
		if reason, ok := p.admitHost(ctx, op.host, op.profile, op.model); !ok {
			return authorizingDispatch{}, admitStartOutcome(reason), reason, nil
		}
		*admitted = true
	}
	// The HTTP admission reads the selected registration afresh. For an
	// activated native host, the actual transport is pinned below.
	upstream, reason := p.admittedHTTP(ctx, op.host, false)
	if reason != "" {
		return authorizingDispatch{}, wire.StartOutcomeUnavailable, reason, nil
	}
	p.mu.Lock()
	op.mu.Lock()
	op.peer = peer
	op.pendingChat = &pendingChatStanding{peer: peer, native: op.chat3.nativeCaller, caller: caller}
	p.pendingStarts[op] = struct{}{}
	op.mu.Unlock()
	p.mu.Unlock()
	var transport *listen.FrameClient
	if activation := op.chat3.activation; activation != nil {
		transport, reason = activation.transport(ctx, op.host)
		if reason != "" {
			return authorizingDispatch{}, wire.StartOutcomeUnavailable, reason, nil
		}
	}
	outcome, reason, wait = p.authorizingStanding(ctx, op)
	observed, current = p.afterAuthorizingRead(ctx, op, caller, peer)
	if !current {
		return observed, wire.StartOutcomeUnavailable, "binding:unavailable", nil
	}
	if outcome != wire.StartOutcomeAccepted {
		return observed, outcome, reason, wait
	}
	if activation := op.chat3.activation; activation != nil {
		if reason := activation.checkTransport(ctx, transport); reason != "" {
			return authorizingDispatch{}, wire.StartOutcomeUnavailable, reason, nil
		}
		observed, current = p.afterAuthorizingRead(ctx, op, caller, peer)
		if !current {
			return observed, wire.StartOutcomeUnavailable, "binding:unavailable", nil
		}
	}
	op.http = upstream
	if !p.commitAuthorizingEvidence(op, caller, peer, func() {
		outcome, reason = p.admitOperationWithActivity(ctx, op, activity)
	}) {
		return authorizingDispatch{callerRenewed: true}, wire.StartOutcomeAccepted, "", nil
	}
	if outcome != wire.StartOutcomeAccepted {
		return authorizingDispatch{}, outcome, reason, nil
	}
	op.chat3.activationTransport = transport
	return authorizingDispatch{ctx: ctx, images: images}, wire.StartOutcomeAccepted, "", nil
}

// afterAuthorizingRead discards any result tied to superseded evidence.
func (p *Provider) afterAuthorizingRead(ctx context.Context, op *operation, caller chatOperationCaller, peer *identity.Peer) (authorizingDispatch, bool) {
	fresh, changed := p.checkedAuthorizingPeer(ctx, op, caller)
	if fresh == peer {
		return authorizingDispatch{ctx: ctx, peer: peer, callerChanged: changed}, true
	}
	return authorizingDispatch{callerChanged: changed, callerRenewed: fresh != nil, callerWaiting: fresh == nil && changed != nil}, false
}

func (p *Provider) commitAuthorizingResult(ctx context.Context, op *operation, caller chatOperationCaller, peer *identity.Peer, commit func()) bool {
	fresh, _ := p.checkedAuthorizingPeer(ctx, op, caller)
	if fresh != peer {
		return false
	}
	return p.commitAuthorizingEvidence(op, caller, peer, commit)
}

func (p *Provider) commitAuthorizingEvidence(op *operation, caller chatOperationCaller, peer *identity.Peer, commit func()) bool {
	if native := op.chat3.nativeCaller; native != nil {
		return native.commitCurrent(peer, p.cfg.Now, commit)
	}
	if caller.commit != nil {
		return caller.commit(peer, commit)
	}
	commit()
	return true
}

func (p *Provider) authorizingStanding(ctx context.Context, op *operation) (wire.StartOutcome, string, chatRightsUnavailable) {
	refusal, err := p.readStanding(ctx, op.subject, op.host, "", true)
	if err != nil {
		wait, _ := err.(chatRightsUnavailable)
		return wire.StartOutcomeUnavailable, "rights:unavailable", wait
	}
	if refusal != "" {
		return wire.StartOutcomeNotPermitted, refusal, nil
	}
	return wire.StartOutcomeAccepted, "", nil
}

func (p *Provider) checkedAuthorizingPeer(ctx context.Context, op *operation, caller chatOperationCaller) (*identity.Peer, <-chan struct{}) {
	if ctx.Err() != nil || !p.stillSelectedHost(op.host) {
		return nil, nil
	}
	if native := op.chat3.nativeCaller; native != nil {
		return native.read(p.cfg.Now)
	}
	if caller.read == nil {
		return nil, nil
	}
	peer := caller.read()
	if ctx.Err() != nil || !p.stillSelectedHost(op.host) {
		return nil, nil
	}
	return peer, nil
}

func setAuthorizingEnd(end *wire.Reply, outcome wire.StartOutcome, reason string) {
	end.Reason = reason
	if outcome == wire.StartOutcomeNotPermitted {
		end.Outcome = wire.ReplyOutcomeRefused
	}
}

func (p *Provider) setAuthorizingRefusal(op *operation, reason string, questions []string) {
	detail := chat3Authority(reason)
	if detail == nil {
		return
	}
	detail.Action = ActionComplete
	if detail.Decision == rights.RefusalDecisionNotGranted && len(questions) > 0 {
		detail.Ask = rights.RefusalAskAvailable
		detail.Question = questions[0]
	}
	op.chat3.authorizingRefusal = detail
}

func (p *Provider) finishAuthorizingChat(start *startAdmission, end wire.Reply) {
	op := start.op
	defer p.runs.Done()
	defer close(op.finished)
	defer op.dropRequest()
	defer op.cancel()
	if start.activity != nil {
		p.releasePendingStart(op, start.activity)
	}
	now := p.cfg.Now()
	op.mu.Lock()
	op.chat3.windowCaller = nil
	if stop := op.stopReason; stop != "" {
		if chat3Authority(stop) != nil {
			end.Outcome, end.Reason = wire.ReplyOutcomeRefused, stop
			if op.chat3.activation != nil && op.chat3.authorizingRefusal == nil {
				p.setAuthorizingRefusal(op, stop, nil)
			}
		} else {
			end.Outcome, end.Reason = wire.ReplyOutcomeCancelled, stop
		}
	} else if p.ctx.Err() != nil {
		end.Outcome, end.Reason = wire.ReplyOutcomeCancelled, "caller"
	}
	op.endChat3Locked(end, now)
	op.mu.Unlock()
	// This operation sent nothing. Its terminal is final for this identity.
	p.chat3History.finish(op.chat3.history, false, now)
	r := Record{ChatVersion: op.chat3.version, Operation: op.id, Route: op.route.name, Rung: op.route.rung, Account: op.subject.Account,
		Program: op.subject.Program, Host: op.host.Name, Model: op.model, Placement: op.placement,
		Outcome: end.Outcome.String(), Reason: end.Reason, WallMS: now.Sub(op.started).Milliseconds(), ChatInputSize: op.chat3.inputSize()}
	op.selection.apply(&r)
	p.record(r)
}
