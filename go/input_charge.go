package inference

import (
	"context"
	"errors"
	"log"
	"sync"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// inputCharge counts the stored inputs one call reads into memory, pictures
// and recordings, in its caller's share of the request table. The store
// names each object's size once the read is authorized; the size is charged
// before a byte is read, and release ends every charge when the call ends. One input
// past the caller's whole share is content:too-large, and inputs that pass
// it together are the call's overflow; bytes that do not fit now are busy.
type inputCharge struct {
	requests *listen.RequestTable
	caller   listen.RequestCaller
	mu       sync.Mutex
	releases []func()
	charged  int64
	err      error
	// single is an err for one input past the whole share.
	single bool
}

type inputChargeKey struct{}

// ChargeOf is the charge a ContentResolver runs with an object's stored size
// after it authorized the read and before it reads a byte; nil charges
// nothing. When the charge fails the resolver reads nothing and answers
// ContentUnavailable; the caller's charge knows why.
func ChargeOf(ctx context.Context) func(size int64) error {
	charge, _ := ctx.Value(inputChargeKey{}).(func(int64) error)
	return charge
}

// inputBound is the most one stored input may hold: the caller's whole
// share of the request table. OpenAbstractions sets no size of its own on a
// model input; the host's limits and the share decide.
func (p *Provider) inputBound() int64 { return p.requests.CallerShareBytes() }

// chargeInputs starts the charge of one call for ctx's caller.
func (p *Provider) chargeInputs(ctx context.Context) *inputCharge {
	return &inputCharge{requests: p.requests, caller: requestCallerOf(ctx)}
}

// requestCallerOf is the caller whose share of the request table counts
// what a call holds: the local peer the gateway or the service bound
// (WithPeer), or the paired runtime of a remote call. A local call that
// names no peer is a fault: it is logged, and its bytes count for the
// unnamed caller.
func requestCallerOf(ctx context.Context) listen.RequestCaller {
	if peer := PeerFromContext(ctx); peer != nil {
		return listen.CallerOf(peer)
	}
	if r := routeOf(ctx); r.name == RouteRemote {
		return listen.PairedCaller(r.domain)
	}
	log.Printf("inference: a call names no caller; what it holds counts for the unnamed caller")
	return listen.CallerOf(&identity.Peer{})
}

func (c *inputCharge) charge(size int64) error {
	release, err := c.take(size)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.charged += size
	c.releases = append(c.releases, release)
	return nil
}

// take charges size beside what the call holds until release, for memory
// the call fills and drops before it sends, such as decoded pixels. A nil
// charge takes nothing. A refusal reads as charge's does (refusal).
func (c *inputCharge) take(size int64) (release func(), err error) {
	if c == nil {
		return func() {}, nil
	}
	release, err = c.requests.Take(c.caller, size)
	if err == nil {
		return release, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// Busy while the call's own inputs already pass the whole share is
	// an overflow no wait cures.
	if errors.Is(err, listen.ErrRequestBusy) && c.charged+size > c.requests.CallerShareBytes() {
		err = listen.ErrFrameTooLarge
	}
	c.err, c.single = err, size > c.requests.CallerShareBytes()
	return nil, err
}

// resolve reads digest, an input of profile, for subject within limit
// through resolver, charged.
func (c *inputCharge) resolve(ctx context.Context, resolver ContentResolver, subject Subject, profile, digest string, limit int64) ([]byte, ContentOutcome) {
	return resolver(context.WithValue(WithInputProfile(ctx, profile), inputChargeKey{}, c.charge), subject, digest, limit)
}

// refusal answers a read the charge ended; reason is empty when the charge
// took every read. overflow is the call's word for inputs that pass the
// share together: the context overflow on chat, content:too-large where a
// call cannot be made shorter.
func (c *inputCharge) refusal(overflow string) (outcome wire.StartOutcome, reason string) {
	c.mu.Lock()
	err, single := c.err, c.single
	c.mu.Unlock()
	switch {
	case err == nil:
		return 0, ""
	case errors.Is(err, listen.ErrFrameTooLarge):
		log.Printf("inference: a call's stored inputs pass its caller's whole share of the request table; the share refused them")
		if single {
			return wire.StartOutcomeInvalid, imageTooLarge
		}
		return wire.StartOutcomeInvalid, overflow
	}
	return wire.StartOutcomeUnavailable, requestBusyReason
}

// release ends every charge. It may run more than once; a nil charge has
// none.
func (c *inputCharge) release() {
	if c == nil {
		return
	}
	c.mu.Lock()
	releases := c.releases
	c.releases = nil
	c.mu.Unlock()
	for _, release := range releases {
		release()
	}
}
