package inference

import "context"

// generationProgress admits prefill only between the engine request and
// the first output. Transport and caller events decide the request lifetime.
// operation.mu owns this evidence.
type generationProgress struct {
	started, output                bool
	prefillProcessed, prefillTotal int64
}

func (g *generationProgress) prefill(processed, total int64) bool {
	if !g.started || g.output || processed <= g.prefillProcessed || processed <= 0 || total <= 0 || processed > total || g.prefillTotal != 0 && total != g.prefillTotal {
		return false
	}
	g.prefillProcessed, g.prefillTotal = processed, total
	return true
}

type generationSendKey struct{}
type executionProgressKey struct{}
type executionPrefillKey struct{}
type executionWaitingKey struct{}

// ReportExecutionWaiting is called by an execution producer whose load waits
// on a word from abstraction-job's waiting-word catalogue (JOB-A15), such as
// card:held_by:another-app from its own resource acquire. A chat@3 request
// reads a queued progress record carrying the word; "" ends the wait with a
// queued record without it. The word passes through unchanged.
func ReportExecutionWaiting(ctx context.Context, word string) {
	if report, ok := ctx.Value(executionWaitingKey{}).(func(string)); ok {
		report(word)
	}
}

// ReportExecutionPrefill admits increasing uncached-token counters validated
// by the selected engine producer. It emits no public progress phase.
// Missing, relayed, finalized and already-generating operations return false.
func ReportExecutionPrefill(ctx context.Context, processed, total int64) bool {
	if report, ok := ctx.Value(executionPrefillKey{}).(func(int64, int64) bool); ok {
		return report(processed, total)
	}
	return false
}

// ReportExecutionProgress is called only by an execution producer when its
// source-owned progress parser confirms a monotonic phase advance. Display
// labels received through a relay never call this callback.
func ReportExecutionProgress(ctx context.Context, phase string) {
	if report, ok := ctx.Value(executionProgressKey{}).(func(string)); ok {
		report(phase)
	}
}

// generationSent is called at the actual outgoing request boundary. Other
// modality requests carry no hook and keep their existing behaviour.
func generationSent(ctx context.Context) {
	if sent, ok := ctx.Value(generationSendKey{}).(func()); ok {
		sent()
	}
}
