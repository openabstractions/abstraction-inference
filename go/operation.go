package inference

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	modelid "github.com/openabstractions/abstraction-model/identity"
	router "github.com/openabstractions/abstraction-router/go"
	watch "github.com/openabstractions/abstraction-watch/go"
)

func familyOf(model string) string { return modelid.Family(model) }

// operation is one admitted request: its retained deltas, its observers and
// the cancellation of its upstream request.
type operation struct {
	chat3 *chat3Run
	// releaseRequest ends the count of the request this operation holds.
	releaseRequest  func()
	cache           chatCacheBinding
	openAICacheRead *int64 // observed by the legacy stream before completion
	live            *liveSession
	id              string
	subject         Subject
	host            *router.Host
	http            *http.Client
	placement       wire.ServedPlace
	bindingID       string
	model           string
	credential      string
	profile         string
	started         time.Time
	capacity        int
	route           route
	// remote is an operation delegated to a remote runtime, which counts its
	// own ceilings.
	remote bool
	// selection is the named policy's choice its end record carries.
	selection selectionNote
	// remoteValues retains receiving authorization values across the ingress
	// call's lifetime. Standing supplies its own current cancellation/deadline.
	remoteValues context.Context
	// peer is the process a local operation was admitted for (WithPeer).
	// Each standing decision names it again, so a decision about a program
	// whose image several processes share names the one that asked.
	peer *identity.Peer
	// pendingChat identifies one admission attempt of an authorizing chat.
	// The operation lock guards publication and removal of this identity.
	pendingChat *pendingChatStanding
	// inputs are the content digests the request names as input, held until
	// the request ends. Set before the operation is admitted; content its
	// stored lists name joins under mu once a later check reads them.
	inputs []string
	// checked is set once the request's content check passed under its own
	// subject: from then on every input it names is one that subject reads.
	checked bool
	// job is the durable job operation that owns this operation, named by a
	// trusted runtime's JobExtension; it selects Provider.limits. Set before
	// the operation is admitted.
	job string

	mu              sync.Mutex
	deltas          []wire.Delta // the retained window; deltas[0] has sequence base
	base            int64
	next            int64
	observe         *watch.Gate
	ended           bool
	finishing       bool
	authorizing     bool // accepted chat awaiting its first usable Rights decision
	endAt           time.Time
	outcome         wire.ReplyOutcome
	stopUnconfirmed bool
	observing       int
	lastObserve     time.Time
	// resumable is true when the last Observe returned its page before the
	// end to a caller still connected: that caller holds the handle and may
	// resume after its own pause (Provider.limits).
	resumable  bool
	stopReason string
	// slept is set when the computer resumed while a call to a host on this
	// machine ran. That call goes on; if it fails, sleep is the reason.
	slept      bool
	generation generationProgress
	timing     requestClock // operation.mu owns all timing facts
	resources  []string     // the resource-table names the engine's lease held
	cancel     context.CancelFunc
	finished   chan struct{}
}

type operationStandingContext struct {
	context.Context
	values context.Context
}

func (c operationStandingContext) Value(key any) any { return c.values.Value(key) }

func (op *operation) standingContext(ctx context.Context) context.Context {
	return op.standingContextForPeer(ctx, op.standingPeer())
}

func (op *operation) standingContextForPeer(ctx context.Context, peer *identity.Peer) context.Context {
	if op.remoteValues == nil {
		return WithPeer(ctx, peer)
	}
	return operationStandingContext{Context: ctx, values: op.remoteValues}
}

func (op *operation) standingPeer() *identity.Peer {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.peer
}

func newOperation(id string, subject Subject, host *router.Host, model, credential string, capacity int, started time.Time) *operation {
	return &operation{id: id, subject: subject, host: host, placement: servedPlace(host), model: model, credential: credential, started: started,
		profile: router.ProfileChat, capacity: capacity, observe: watch.NewGate(watch.DefaultWaiters), lastObserve: started, finished: make(chan struct{})}
}

// checkedInputs marks the request's named content as checked under its
// subject.
func (op *operation) checkedInputs() {
	op.mu.Lock()
	op.checked = true
	op.mu.Unlock()
}

// nameInputs adds content the request names once its stored lists are read.
func (op *operation) nameInputs(digests []string) {
	op.mu.Lock()
	defer op.mu.Unlock()
	named := make(map[string]struct{}, len(op.inputs)+len(digests))
	for _, digest := range op.inputs {
		named[digest] = struct{}{}
	}
	for _, digest := range digests {
		if _, ok := named[digest]; !ok {
			named[digest] = struct{}{}
			op.inputs = append(op.inputs, digest)
		}
	}
}

func (op *operation) isEnded() bool {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.ended
}

func (op *operation) usesStartCapacity() bool {
	op.mu.Lock()
	defer op.mu.Unlock()
	return !op.ended && !op.authorizing
}

func (op *operation) endedAt() (bool, time.Time) {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.ended, op.endAt
}

func (op *operation) endedOutcome() (wire.ReplyOutcome, bool) {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.outcome, op.ended
}

func (op *operation) noteUnconfirmedStop() {
	op.mu.Lock()
	defer op.mu.Unlock()
	op.stopUnconfirmed = true
}

func (op *operation) hasUnconfirmedStop() bool {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.stopUnconfirmed
}

func (op *operation) cancellationResult(stopped bool) (wire.Cancellation, bool) {
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.stopUnconfirmed {
		return wire.Cancellation{Outcome: wire.CancelOutcomeUnavailable}, op.ended
	}
	outcome := op.outcome
	if stopped && outcome == wire.ReplyOutcomeCancelled {
		return wire.Cancellation{Outcome: wire.CancelOutcomeCancelled, ReplyOutcome: &outcome}, op.ended
	}
	return wire.Cancellation{Outcome: wire.CancelOutcomeEnded, ReplyOutcome: &outcome}, op.ended
}

func (op *operation) idleSince(now time.Time) time.Duration {
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.authorizing || op.observing > 0 {
		return 0
	}
	return now.Sub(op.lastObserve)
}

func (op *operation) observeBegin() {
	op.mu.Lock()
	op.observing++
	op.mu.Unlock()
}

// observeEnd ends one Observe at now. resumable says it returned its page
// before the end to a caller still connected; an Observe its caller left
// mid-wait, or one that read the end, is not. It reports whether op's idle
// and retention limits became shorter (Provider.limits).
func (op *operation) observeEnd(now time.Time, resumable bool) bool {
	op.mu.Lock()
	defer op.mu.Unlock()
	op.observing--
	op.lastObserve = now
	shorter := op.resumable && !resumable
	op.resumable = resumable
	return shorter
}

func (op *operation) isResumable() bool {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.resumable
}

// stop cancels the upstream request with reason, once. It reports whether this
// call stopped an unended operation.
func (op *operation) stop(reason string) bool {
	op.mu.Lock()
	cancel := op.stopLocked(reason)
	op.mu.Unlock()
	if cancel == nil {
		return false
	}
	cancel()
	return true
}

func (op *operation) recordStandingStop(peer *identity.Peer, reason string, pending *pendingChatStanding) context.CancelFunc {
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.peer != peer || pending != nil && op.pendingChat != pending {
		return nil
	}
	return op.stopLocked(reason)
}

func (op *operation) stopLocked(reason string) context.CancelFunc {
	if op.ended || op.finishing || op.stopReason != "" {
		return nil
	}
	op.stopReason = reason
	return op.cancel
}

// stopIdle cancels only if the operation is still idle at the cancellation
// point. The watchdog selects candidates without holding the operation lock;
// an Observe may begin between that selection and this call.
func (op *operation) stopIdle(now time.Time, idle time.Duration) bool {
	op.mu.Lock()
	if op.ended || op.finishing || op.authorizing || op.stopReason != "" || op.observing > 0 || now.Sub(op.lastObserve) < idle {
		op.mu.Unlock()
		return false
	}
	op.stopReason = "idle"
	cancel := op.cancel
	op.mu.Unlock()
	cancel()
	return true
}

func (op *operation) stopped() string {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.stopReason
}

// interruptSleep ends a call to a hosted provider that was running when the
// computer resumed from sleep: its connection did not survive. A host on this
// machine slept too and continues, so its call goes on. An operation still
// authorizing is not yet a model call.
func (op *operation) interruptSleep() bool {
	op.mu.Lock()
	if op.ended || op.finishing || op.authorizing || op.stopReason != "" || op.cancel == nil {
		op.mu.Unlock()
		return false
	}
	if !op.host.Hosted {
		op.slept = true
		op.mu.Unlock()
		return false
	}
	op.stopReason = SleepInterruptedReason
	cancel := op.cancel
	op.mu.Unlock()
	cancel()
	return true
}

// afterSleep names sleep as the reason of a call that failed after the
// computer resumed during it, so the caller repeats it.
func (op *operation) afterSleep(end wire.Reply) wire.Reply {
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.slept && end.Outcome == wire.ReplyOutcomeUnavailable {
		end.Reason = SleepInterruptedReason
	}
	return end
}

// holdAwake holds the machine awake in the caller's name until the returned
// function runs. The model call never waits for the hold.
func (p *Provider) holdAwake(ctx context.Context, op *operation) func() {
	if p.cfg.Wake == nil {
		return func() {}
	}
	ended := make(chan struct{})
	p.runs.Add(1)
	go func() {
		defer p.runs.Done()
		release, err := p.cfg.Wake(ctx, op.subject, "model call "+op.model+" on "+op.host.Name)
		if err != nil {
			p.report(fmt.Errorf("inference: wake for %s: %w", op.subject.Program, err))
		}
		if release == nil {
			return
		}
		<-ended
		release()
	}()
	return func() { close(ended) }
}

// emit appends one delta, numbering it, and wakes observers. The end delta
// marks the operation ended.
func (op *operation) emit(d wire.Delta, now time.Time) {
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.ended {
		return
	}
	if op.chat3 != nil {
		if d.End != nil {
			op.endChat3Locked(*d.End, now)
		}
		return
	}
	if d.Part != nil && (d.Part.Text != "" || d.Part.Arguments != "" || d.Part.Name != "") {
		op.timing.token(now)
		op.generation.output = true
	}
	d.Sequence = op.next
	op.next++
	op.deltas = append(op.deltas, d)
	if over := len(op.deltas) - op.capacity; over > 0 {
		op.deltas = append([]wire.Delta(nil), op.deltas[over:]...)
		op.base += int64(over)
	}
	if d.Kind == wire.DeltaKindEnd {
		op.ended, op.endAt = true, now
		switch {
		case d.End != nil:
			op.outcome = d.End.Outcome
		case d.LiveEnd != nil:
			op.outcome = d.LiveEnd.Outcome
		case d.ImageEnd != nil:
			op.outcome = d.ImageEnd.Outcome
			op.stopUnconfirmed = op.stopUnconfirmed || imageStopUnconfirmed(d.ImageEnd.Outcome, d.ImageEnd.Reason)
		case d.TranscriptionEnd != nil:
			op.outcome = d.TranscriptionEnd.Outcome
		case d.SpeechEnd != nil:
			op.outcome = d.SpeechEnd.Outcome
		default:
			op.outcome = wire.ReplyOutcomeUnavailable
		}
	}
	op.observe.Advance()
}

// deltaBytes is a delta's compact JSON size, the measure max_bytes bounds.
func deltaBytes(d wire.Delta) int64 {
	raw, err := json.Marshal(d)
	if err != nil {
		return 1 << 16
	}
	return int64(len(raw))
}

// page reads from cursor, waiting once up to wait for a first delta.
func (op *operation) page(ctx context.Context, cursor, maxDeltas, maxBytes int64, wait time.Duration) wire.DeltaPage {
	return op.pageChecked(ctx, cursor, maxDeltas, maxBytes, wait, func() error { return nil })
}

func (op *operation) pageChecked(ctx context.Context, cursor, maxDeltas, maxBytes int64, wait time.Duration, recheck func() error) wire.DeltaPage {
	out := wire.DeltaPage{Outcome: wire.PageOutcomePage, Deltas: []wire.Delta{}, Next: cursor}
	outcome, err := op.observe.Wait(ctx, wait, watch.Probe{
		Read: func() (bool, error) {
			op.mu.Lock()
			defer op.mu.Unlock()
			if cursor < op.base {
				out = wire.DeltaPage{Outcome: wire.PageOutcomeGap, Deltas: []wire.Delta{}, Next: op.base}
				return true, nil
			}
			if cursor > op.next {
				out = wire.DeltaPage{Outcome: wire.PageOutcomeInvalid, Deltas: []wire.Delta{}, Next: cursor}
				return true, nil
			}
			out = wire.DeltaPage{Outcome: wire.PageOutcomePage, Deltas: []wire.Delta{}, Next: cursor}
			var used int64
			for i := cursor - op.base; i < int64(len(op.deltas)) && int64(len(out.Deltas)) < maxDeltas; i++ {
				d := op.deltas[i]
				size := deltaBytes(d)
				if len(out.Deltas) > 0 && used+size > maxBytes {
					break
				}
				used += size
				out.Deltas = append(out.Deltas, d)
				out.Next = d.Sequence + 1
				if d.Kind == wire.DeltaKindEnd {
					out.AtEnd = true
				}
			}
			if op.ended && out.Next == op.next {
				out.AtEnd = true
			}
			return cursor < op.next || op.ended, nil
		}, Recheck: recheck,
	})
	if ctx.Err() != nil {
		return wire.DeltaPage{Outcome: wire.PageOutcomePage, Deltas: []wire.Delta{}, Next: cursor}
	}
	if err != nil || outcome == watch.Busy {
		return wire.DeltaPage{Outcome: wire.PageOutcomeUnavailable, Deltas: []wire.Delta{}, Next: cursor}
	}
	return out
}

// run performs the upstream request and ends the operation with its reply.
func (p *Provider) run(ctx context.Context, op *operation, adapter adapter, req wire.Request, images map[string][]byte, headers map[string]string) {
	defer p.runs.Done()
	defer close(op.finished)
	defer op.dropRequest()
	defer op.cancel()
	var nativeCaller *nativeChatCaller
	if op.chat3 != nil && op.chat3.nativeCaller != nil {
		// A Darwin Unix session remains the caller's connection through
		// execution. Its last close can still cancel the request.
		nativeCaller = op.chat3.nativeCaller
		defer nativeCaller.close()
	}
	defer p.holdAwake(ctx, op)()
	op.mu.Lock()
	op.timing.begin(op.started, p.cfg.Now())
	op.mu.Unlock()
	s := &stream{op: op, now: p.cfg.Now, report: p.report, resumeIdle: p.cfg.ResumeIdle}
	ctx = context.WithValue(ctx, executionCacheScopeKey{}, op.cache)
	ctx = context.WithValue(ctx, executionObservationKey{}, func(value ExecutionObservation) *int64 {
		op.mu.Lock()
		defer op.mu.Unlock()
		return op.timing.observeExecution(value)
	})
	if op.chat3 != nil {
		if use := op.chat3.request.Use; use != nil {
			ctx = context.WithValue(ctx, executionUseKey{}, *use)
		}
		ctx = context.WithValue(ctx, freeCapacityKey{}, chat3HasGuarantee(op.chat3.request, wire.ChatGuaranteeFreeCapacity))
	}
	ctx = context.WithValue(ctx, generationSendKey{}, func() {
		if wireAdapters[op.host.Wire].relay {
			return
		}
		op.mu.Lock()
		defer op.mu.Unlock()
		op.timing.send(p.cfg.Now())
		op.generation.started = true
	})
	if !wireAdapters[op.host.Wire].relay {
		ctx = context.WithValue(ctx, executionPrefillKey{}, func(processed, total int64) bool {
			op.mu.Lock()
			defer op.mu.Unlock()
			if op.ended || op.finishing || op.stopReason != "" {
				return false
			}
			return op.generation.prefill(processed, total)
		})
		ctx = context.WithValue(ctx, executionProgressKey{}, func(phase string) {
			if phase == "" {
				return
			}
			now := p.cfg.Now()
			if op.chat3 != nil {
				progress := wire.ChatProgress{Phase: wire.ChatProgressPhase(phase)}
				if err := op.emitChat3(wire.ChatEvent{Kind: wire.ChatEventKindProgress, Progress: &progress}, now); err != nil {
					p.report(err)
					return
				}
			}
		})
		waiting := ""
		ctx = context.WithValue(ctx, executionWaitingKey{}, func(word string) {
			op.mu.Lock()
			changed := word != waiting
			waiting = word
			op.mu.Unlock()
			if !changed || op.chat3 == nil {
				return
			}
			progress := wire.ChatProgress{Phase: wire.ChatProgressPhaseQueued, Waiting: word}
			if err := op.emitChat3(wire.ChatEvent{Kind: wire.ChatEventKindProgress, Progress: &progress}, p.cfg.Now()); err != nil {
				p.report(err)
			}
		})
	}
	var end wire.Reply
	reason, ready := "", true
	if p.cfg.WaitExecution != nil && (op.chat3 == nil || op.chat3.activation == nil) {
		prepared := p.cfg.WaitExecution(WithAdmissionProfile(ctx, "chat"), op.host, op.model)
		reason, ready = prepared.Reason, prepared.Ready
		op.mu.Lock()
		op.timing.prepare(prepared.Timing)
		op.resources = append([]string(nil), prepared.Resources...)
		op.mu.Unlock()
	}
	window, input, over := int64(0), int64(0), false
	if ready {
		window, input, over = p.windowOverflow(ctx, op.host, op.model, req)
	}
	if nativeCaller != nil {
		nativeCaller.stopDisconnected()
	}
	if nativeCaller != nil && ctx.Err() != nil {
		end = wire.Reply{Outcome: wire.ReplyOutcomeCancelled, Reason: "caller", StopReason: wire.StopReasonNoStop}
	} else if over {
		end = overflowed(window, input)
	} else if ready {
		if op.chat3 != nil {
			end = p.runChat3(ctx, op, req, images, headers)
		} else if op.profile == router.ProfileChat {
			end = adapter.run(ctx, op.http, op.host, op.model, p.chatOutputRequest(op.host, op.model, req), images, headers, s)
		} else {
			end = adapter.run(ctx, op.http, op.host, op.model, req, images, headers, s)
		}
	} else {
		end = wire.Reply{Outcome: wire.ReplyOutcomeUnavailable, Reason: reason, StopReason: wire.StopReasonNoStop}
	}
	// Decode ends at the adapter boundary. Credential accounting and terminal
	// publication below do not become model generation time.
	op.mu.Lock()
	op.timing.finish(p.cfg.Now())
	op.mu.Unlock()
	clear(headers)
	uncertain := executionUncertain(op, end.Outcome, end.Reason)
	if op.chat3 != nil && end.Outcome == wire.ReplyOutcomeUnavailable && end.Reason == "remote:uncertain" {
		uncertain = true
	}
	if reason := op.stopped(); reason != "" && !uncertain {
		outcome := wire.ReplyOutcomeCancelled
		if reason == SleepInterruptedReason {
			outcome = wire.ReplyOutcomeUnavailable
		}
		end.Outcome, end.Reason, end.StopReason = outcome, reason, wire.StopReasonNoStop
	} else if p.ctx.Err() != nil && !uncertain {
		end.Outcome, end.Reason, end.StopReason = wire.ReplyOutcomeCancelled, "caller", wire.StopReasonNoStop
	} else if end.Outcome == wire.ReplyOutcomeRefused {
		end.Reason = p.withObservedWindow(end.Reason, op.host.Name, op.model)
	} else if !uncertain {
		end = op.afterSleep(end)
	}
	end.Host, end.Model = op.host.Name, op.model
	end.Message = wire.Message{Role: wire.RoleAssistant, Parts: []wire.Part{}}
	if op.credential != "" && p.cfg.Ceilings != nil && !op.remote {
		var micros int64
		if end.Cost != nil {
			micros = end.Cost.Micros
		}
		err := p.cfg.Ceilings.addModalitiesForSubject(op.credential, op.subject, addObservedCount(end.Usage.Input, end.Usage.Output), micros, 0, 0, 0, end.Cost != nil)
		if err != nil {
			p.report(err)
		}
	}
	now := p.cfg.Now()
	op.mu.Lock()
	if op.chat3 != nil {
		usage := op.chat3.result.Usage
		if op.timing.facts.ReusedTokens == nil {
			op.timing.facts.ReusedTokens = count(usage.CacheRead)
		}
		if op.timing.facts.PrefillTokens == nil && usage.Input != nil && usage.CacheRead != nil && *usage.Input >= *usage.CacheRead && *usage.CacheRead >= 0 {
			value := *usage.Input - *usage.CacheRead
			op.timing.facts.PrefillTokens = &value
		}
	}
	timing := op.timing.facts
	op.mu.Unlock()
	op.emit(wire.Delta{Kind: wire.DeltaKindEnd, End: &end}, now)
	if op.chat3 != nil {
		p.chat3History.finish(op.chat3.history, end.Outcome == wire.ReplyOutcomeUnavailable && !uncertain, now)
	}
	r := Record{Operation: op.id, Route: op.route.name, Rung: op.route.rung, Account: op.subject.Account, Program: op.subject.Program, Host: op.host.Name,
		Model: op.model, Placement: op.placement, Family: familyOf(op.model), Credential: op.credential, Outcome: end.Outcome.String(),
		Reason: end.Reason, TokensIn: end.Usage.Input, TokensOut: end.Usage.Output, WallMS: now.Sub(op.started).Milliseconds(),
		Domain: op.route.domain, Claim: op.route.claim, Timing: &timing}
	r.setupOf(op.host)
	r.Resources = op.resources
	if op.openAICacheRead != nil {
		r.ChatUsage = &wire.ChatUsage{CacheRead: op.openAICacheRead}
	}
	if op.chat3 != nil {
		r.ChatVersion = op.chat3.version
		r.ChatInputSize = op.chat3.inputSize()
		op.mu.Lock()
		if terminal := op.chat3.terminal; terminal != nil {
			r.DelegatedTiming = op.delegatedTimingLocked()
			r.Outcome, r.Reason = terminal.Outcome.String(), terminal.Cause
			if strings.HasPrefix(r.Reason, "upstream:") {
				r.Reason, _, _ = strings.Cut(r.Reason, ": ")
			}
			if terminal.FinishReason != nil {
				r.FinishReason = string(*terminal.FinishReason)
			}
			{
				u := terminal.Usage
				for _, field := range []**int64{&u.Input, &u.Output, &u.CacheRead, &u.CacheWrite, &u.Reasoning} {
					if *field != nil {
						value := **field
						*field = &value
					}
				}
				r.ChatUsage = &u
			}
		}
		op.mu.Unlock()
	}
	op.selection.apply(&r)
	if op.remote {
		r.Domain = op.host.Domain
	}
	if op.credential != "" && p.cfg.Ceilings != nil && !op.remote {
		r.Ceiling = p.cfg.Ceilings.State(op.credential)
	}
	p.record(r)
}

// stream turns adapter events into numbered deltas with stable part indexes.
type stream struct {
	resumeIdle time.Duration
	op         *operation
	now        func() time.Time
	// report hears a fault no caller is left to receive; nil drops it.
	report func(error)
}

// fault hands err to report.
func (s *stream) fault(err error) {
	if err != nil && s != nil && s.report != nil {
		s.report(err)
	}
}

// UpstreamCleanupBudget bounds the cancel a run sends upstream for an
// operation whose caller has gone. No caller deadline is left to derive it
// from, and the cancel must not hold the run's goroutine.
const UpstreamCleanupBudget = 5 * time.Second

// upstreamCleanup is the context of that cancel: ctx's values without its
// cancellation, ending after UpstreamCleanupBudget.
func upstreamCleanup(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), UpstreamCleanupBudget)
}

func (s *stream) part(index int64, part wire.Part) {
	s.op.emit(wire.Delta{Kind: wire.DeltaKindPart, Index: index, Part: &part}, s.now())
}

func (s *stream) usage(u wire.Usage) {
	s.op.emit(wire.Delta{Kind: wire.DeltaKindUsage, Usage: &u}, s.now())
}

func (s *stream) token() {
	if s == nil || s.op == nil {
		return
	}
	now := time.Now()
	if s.now != nil {
		now = s.now()
	}
	s.op.mu.Lock()
	s.op.timing.token(now)
	s.op.generation.output = true
	s.op.mu.Unlock()
}

func (s *stream) engine(t *engineTimings) {
	if s == nil || s.op == nil {
		return
	}
	s.op.mu.Lock()
	s.op.timing.engine(t)
	s.op.mu.Unlock()
}

// beginCompletion orders cancellation before publication of a generated result.
// Once publication starts, Cancel waits for its outcome; storage I/O runs without
// holding the operation mutex. The worker must always emit a terminal delta.
func (op *operation) beginCompletion() bool {
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.ended || op.stopReason != "" || op.finishing {
		return false
	}
	op.finishing = true
	return true
}
