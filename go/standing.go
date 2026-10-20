package inference

import (
	"context"
	"errors"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	rightsclient "github.com/openabstractions/abstraction-rights/go/client"
	"github.com/openabstractions/abstraction-rights/go/service/enforce"
	router "github.com/openabstractions/abstraction-router/go"
)

// standingInterval is how often the watchdog decides every running operation
// again (Recheck), so a rule that expires, which commits no change, ends what
// it admitted within one interval (CONTRACT.md INF-A6). It is the resource
// service's expiry clock, which ends a revoked lease on the same beat.
const standingInterval = 5 * time.Second

// A StandingDecider decides again, asking nobody, whether subject may still
// do what an operation it started does: complete on the model server named
// host and, when credential is not empty, use that credential. It answers ""
// while both are permitted, a refusal word in Start's reason form
// (rights:<word> or credential:<word>) when either is refused, and an error
// when no decision could be obtained (INF-A6). Its context carries the
// operation's selected host binding through enforce.ExpectedHostBinding.
type StandingDecider func(ctx context.Context, subject Subject, host, credential string) (refusal string, err error)

// errStandingUnavailable is a standing decision that could not be obtained.
var errStandingUnavailable = errors.New("inference: standing decision unavailable")

// standing decides again for subject on host and credential (INF-A6). Without
// Config.Standing it decides complete through Decide and no credential, which
// is what a leaf provider's static decision needs.
func (p *Provider) standing(ctx context.Context, subject Subject, host *router.Host, credential string) (string, error) {
	return p.readStanding(ctx, subject, host, credential, false)
}

// standingAwaited decides like standing. While Rights is settling the host's
// binding, such as when admission just launched the host, it waits for the
// next Rights or binding change while the caller still listens for the reply.
func (p *Provider) standingAwaited(ctx context.Context, subject Subject, host *router.Host, credential string) (string, error) {
	first := true
	for {
		refusal, err := p.readStanding(ctx, subject, host, credential, true)
		wait, settling := err.(chatRightsUnavailable)
		if !settling {
			return refusal, err
		}
		waitCtx, cancel := withinReply(ctx)
		changed := wait.AwaitRightsChange(waitCtx, first, nil)
		cancel()
		if !changed {
			p.report(wait)
			return "", errStandingUnavailable
		}
		first = false
	}
}

func (p *Provider) readStanding(ctx context.Context, subject Subject, host *router.Host, credential string, authorizing bool) (string, error) {
	ctx = enforce.WithExpectedHostBinding(ctx, host.Name, host.BindingID)
	if authorizing {
		ctx = chatRightsDecisionContext{ctx}
	}
	if p.cfg.Standing != nil {
		refusal, err := p.cfg.Standing(ctx, subject, host.Name, credential)
		if err != nil || ctx.Err() != nil {
			if wait, ok := err.(chatRightsUnavailable); authorizing && ok && ctx.Err() == nil {
				return "", wait
			}
			p.report(err)
			return "", errStandingUnavailable
		}
		return refusal, nil
	}
	word, err := p.cfg.Decide(ctx, subject, ActionComplete, ResourceHost(host.Name))
	if err != nil || ctx.Err() != nil {
		if wait, ok := err.(chatRightsUnavailable); authorizing && ok && ctx.Err() == nil {
			return "", wait
		}
		p.report(err)
		return "", errStandingUnavailable
	}
	outcome, _ := rightsclient.ParseDecisionOutcome(word)
	switch {
	case outcome == rightsclient.DecisionOutcomePermitted:
		return "", nil
	case enforce.Evaluated(outcome):
		return "rights:" + word, nil
	}
	return "", errStandingUnavailable
}

// standingOf decides again for op: complete on its server, and the
// credential it applied here. An operation delegated to a remote runtime
// applied no credential here; that runtime decides its own.
func (p *Provider) standingOf(ctx context.Context, op *operation) (string, error) {
	credential := op.credential
	if op.remote {
		credential = ""
	}
	return p.standing(op.standingContext(ctx), op.subject, op.host, credential)
}

// Recheck decides every running operation again and stops each one whose
// rule no longer permits it: a revoked, blocked or expired grant on complete
// for its server or on the credential it applied (INF-A6). A stopped operation
// ends cancelled with the refusal as its reason. A decision that could not be
// obtained stops nothing here; a live session's next input is refused while
// it lasts. The watchdog calls it every standingInterval, and a composition
// also calls it on each committed rights change (abstraction-rights
// RIGHTS-R23), so a revoke ends what it admitted before the edit replies.
func (p *Provider) Recheck(ctx context.Context) {
	_ = p.RecheckChecked(ctx)
}

// pendingChatStanding is immutable after publication. A second attempt can
// have the same peer and caller, but owns a different pending identity.
type pendingChatStanding struct {
	peer   *identity.Peer
	native *nativeChatCaller
	caller chatOperationCaller
}

// RecheckChecked preserves unavailable work and reports every decision it
// could not obtain. A rights editor can distinguish saved policy from complete
// settlement; periodic Recheck keeps its existing uncertainty behavior.
func (p *Provider) RecheckChecked(ctx context.Context) error {
	p.mu.Lock()
	type standingCheck struct {
		op      *operation
		pending *pendingChatStanding
	}
	operations := make([]standingCheck, 0, len(p.ops)+len(p.pendingStarts))
	for op := range p.pendingStarts {
		op.mu.Lock()
		operations = append(operations, standingCheck{op: op, pending: op.pendingChat})
		op.mu.Unlock()
	}
	for _, op := range p.ops {
		// A newly accepted chat has no standing to withdraw until its
		// final admission check publishes it in pendingStarts.
		if op.usesStartCapacity() {
			operations = append(operations, standingCheck{op: op})
		}
	}
	p.mu.Unlock()
	type holding struct {
		subject                   Subject
		host, binding, credential string
		peer                      *identity.Peer
		remoteOperation           *operation
	}
	decided := map[holding]string{}
	var failure error
	for _, check := range operations {
		op, pending := check.op, check.pending
		if err := ctx.Err(); err != nil {
			return errors.Join(failure, err)
		}
		if op.isEnded() || op.host == nil {
			continue
		}
		credential := op.credential
		if op.remote {
			credential = ""
		}
		var peer *identity.Peer
		if pending == nil {
			peer = op.standingPeer()
		} else {
			peer = pending.peer
			if pending.native != nil {
				current, _ := pending.native.read(p.cfg.Now)
				if current == nil || current != peer {
					// The authorizing worker will settle again with current evidence.
					continue
				}
			} else if pending.caller.commit != nil && pending.caller.read() != peer {
				continue
			}
		}
		key := holding{subject: op.subject, host: op.host.Name, binding: op.host.BindingID, credential: credential, peer: peer}
		if op.remoteValues != nil {
			key.remoteOperation = op
		}
		refusal, ok := decided[key]
		if !ok {
			var err error
			refusal, err = p.standing(op.standingContextForPeer(ctx, peer), op.subject, op.host, credential)
			if err != nil {
				failure = errors.Join(failure, err)
				refusal = ""
			}
			decided[key] = refusal
		}
		if refusal != "" {
			var cancel context.CancelFunc
			record := func() { cancel = op.recordStandingStop(peer, refusal, pending) }
			switch {
			case pending != nil && pending.native != nil:
				pending.native.commitCurrent(peer, p.cfg.Now, record)
			case pending != nil && pending.caller.commit != nil:
				if pending.caller.read() == peer && ctx.Err() == nil {
					pending.caller.commit(peer, record)
				}
			default:
				record()
			}
			if cancel != nil {
				cancel()
			}
		}
	}
	return errors.Join(failure, ctx.Err())
}
