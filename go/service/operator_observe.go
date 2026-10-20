package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	watch "github.com/openabstractions/abstraction-watch/go"
	"github.com/openabstractions/abstraction-watch/go/cursor"
)

// OperatorReads names the operator@1 reads whose rule one caller holds
// (INF-P1): Hosts, Gateway and the standard-port read on host.manage, Keys on key.issue and
// Requests on audit.read.
type OperatorReads struct {
	Hosts, Keys, Requests bool
}

func (r OperatorReads) any() bool { return r.Hosts || r.Keys || r.Requests }

// OperatorObserver serves operator@1 ObserveOperator beside Operator
// (INF-P6). A host whose Operator does not implement it reads unavailable.
type OperatorObserver interface {
	// OperatorReads decides which reads' rules caller holds now. An error is
	// a decision outage.
	OperatorReads(ctx context.Context, caller inference.Subject) (OperatorReads, error)
	// OperatorStamp encodes what the reads in reads would answer now, without
	// fields that change only as time passes. It reads nothing else and
	// starts no survey.
	OperatorStamp(ctx context.Context, reads OperatorReads) ([]byte, error)
	// OperatorChanges advances on each change one of the reads would show.
	OperatorChanges() *watch.Gate
}

var (
	errObserveForbidden = errors.New("inference: operator observe forbidden")
	errObserveMoved     = errors.New("inference: operator rules changed during the read")
)

var operatorCursor = cursor.Codec{Separator: ":", Scoped: true}

func (r *operatorReceiver) ObserveOperator(after string, waitMS int64) (wire.OperatorObservation, error) {
	refusal := func(outcome wire.OperatorObservationOutcome) (wire.OperatorObservation, error) {
		next := ""
		if outcome == wire.OperatorObservationOutcomeGap {
			next = after
		}
		return wire.OperatorObservation{Outcome: outcome, Next: next}, nil
	}
	observer, ok := r.host.Operator.(OperatorObserver)
	if !ok || observer.OperatorChanges() == nil {
		return refusal(wire.OperatorObservationOutcomeUnavailable)
	}
	ctx := r.ctx
	if r.call != nil {
		ctx = r.call.WaitContext()
	}
	caller := r.caller()
	if caller.Program == "" {
		return refusal(wire.OperatorObservationOutcomeForbidden)
	}
	reads, err := observer.OperatorReads(ctx, caller)
	switch {
	case err != nil:
		return refusal(wire.OperatorObservationOutcomeUnavailable)
	case !reads.any():
		return refusal(wire.OperatorObservationOutcomeForbidden)
	}
	if waitMS < 0 || waitMS > 30000 || len(after) > 256 || !utf8.ValidString(after) {
		return refusal(wire.OperatorObservationOutcomeInvalid)
	}
	bound, _ := json.Marshal(caller)
	sum := sha256.Sum256(bound)
	scope := hex.EncodeToString(sum[:])
	if after != "" {
		envelope, ok := operatorCursor.Parse(after)
		if !ok || !envelope.Hex(16, 32, 32) {
			return refusal(wire.OperatorObservationOutcomeInvalid)
		}
		if !envelope.Bound(r.host.operatorEpoch, scope) {
			return refusal(wire.OperatorObservationOutcomeGap)
		}
	}
	// The wait ends in time for the answer to reach the caller: within the
	// caller's timeout_ms when its frame carries one, and within callBudget.
	end := time.Now().Add(time.Duration(waitMS) * time.Millisecond)
	if deadline, ok := r.ctx.Deadline(); ok && deadline.Add(-replyMargin).Before(end) {
		end = deadline.Add(-replyMargin)
	}
	gate := observer.OperatorChanges()
	for {
		var next string
		used := reads
		outcome, err := gate.Wait(ctx, max(time.Until(end), 0), watch.Probe{
			Read: func() (bool, error) {
				stamp, e := observer.OperatorStamp(ctx, used)
				if e != nil {
					return false, e
				}
				digest := sha256.New()
				digest.Write([]byte{bit(used.Hosts), bit(used.Keys), bit(used.Requests)})
				digest.Write(stamp)
				next = operatorCursor.Encode(cursor.Envelope{Epoch: r.host.operatorEpoch, Scope: scope, Payload: hex.EncodeToString(digest.Sum(nil))})
				return next != after, nil
			},
			// The rules are decided again after every read and wake; a
			// read made under rules that have since changed is read again.
			Recheck: func() error {
				if e := r.host.ctx.Err(); e != nil {
					return e
				}
				if r.call != nil {
					if e := r.call.Recheck(); e != nil {
						return errObserveForbidden
					}
				}
				now, e := observer.OperatorReads(ctx, caller)
				switch {
				case e != nil:
					return e
				case !now.any():
					return errObserveForbidden
				case now != used:
					reads = now
					return errObserveMoved
				}
				return nil
			},
		})
		switch {
		case errors.Is(err, errObserveMoved):
			continue
		case errors.Is(err, errObserveForbidden):
			return refusal(wire.OperatorObservationOutcomeForbidden)
		case err != nil:
			if ctx.Err() != nil {
				return wire.OperatorObservation{}, ctx.Err()
			}
			return refusal(wire.OperatorObservationOutcomeUnavailable)
		}
		switch outcome {
		case watch.Answered:
			return wire.OperatorObservation{Outcome: wire.OperatorObservationOutcomeChanged, Next: next}, nil
		case watch.Unchanged:
			return wire.OperatorObservation{Outcome: wire.OperatorObservationOutcomeUnchanged, Next: next}, nil
		}
		return refusal(wire.OperatorObservationOutcomeUnavailable)
	}
}

func bit(b bool) byte {
	if b {
		return 1
	}
	return 0
}
