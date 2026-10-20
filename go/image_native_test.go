package inference

import (
	"context"
	"errors"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

func TestNativeImageCancellationAfterAcceptedStartCancelsKnownOperation(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	stop()
	var cancelled string
	if !cancelledAfterNativeStart(ctx, wire.Admission{Outcome: wire.StartOutcomeAccepted, Operation: "known-provider-operation"}, func(id string) { cancelled = id }) {
		t.Fatal("cancelled context continued to Observe")
	}
	if cancelled != "known-provider-operation" {
		t.Fatalf("cancelled operation %q", cancelled)
	}
	if cancelledAfterNativeStart(context.Background(), wire.Admission{Outcome: wire.StartOutcomeAccepted, Operation: "live"}, func(string) { t.Fatal("live operation cancelled") }) {
		t.Fatal("live context refused")
	}
}

func TestNativeImageCancellationKeepsTheAlreadyReceivedUnconfirmedEnd(t *testing.T) {
	const cursor = 17
	for _, tc := range []struct {
		name          string
		active        bool
		hadResults    bool
		lost          bool
		change        func(*wire.DeltaPage)
		wantPreserved bool
		wantResults   bool
	}{
		{name: "cancelled after receive", wantPreserved: true},
		{name: "active", active: true},
		{name: "already delivered an image", hadResults: true, wantResults: true},
		{name: "lost reply", lost: true},
		{name: "incorrect cursor", change: func(p *wire.DeltaPage) { p.Deltas[0].Sequence++ }},
		{name: "unflagged terminal", change: func(p *wire.DeltaPage) { p.Deltas[1].ImageEnd.Reason = "native:unreachable" }},
		{name: "terminal with images", wantResults: true, change: func(p *wire.DeltaPage) { p.Deltas[1].ImageEnd.Images = 1 }},
		{name: "result on terminal page", wantResults: true, change: func(p *wire.DeltaPage) {
			p.Deltas[0] = wire.Delta{Sequence: cursor, Kind: wire.DeltaKindImageResult, ImageResult: &wire.ImageResult{}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			end := wire.ImageReply{Outcome: wire.ReplyOutcomeUnavailable, Reason: engineStopUnconfirmed,
				Host: "fixture-native", Model: "fixture-model", Deliveries: []wire.Delivery{}}
			page := wire.DeltaPage{Outcome: wire.PageOutcomePage, AtEnd: true, Next: cursor + 2, Deltas: []wire.Delta{
				{Sequence: cursor, Kind: wire.DeltaKindImageProgress, ImageProgress: &wire.ImageProgress{Message: "stopping"}},
				{Sequence: cursor + 1, Kind: wire.DeltaKindEnd, ImageEnd: &end},
			}}
			if tc.change != nil {
				tc.change(&page)
			}
			var observeErr error
			if tc.lost {
				observeErr = errors.New("fixture transport lost the reply")
			}
			if !tc.active {
				stop()
			}
			cleanupCalls := 0
			var carriedResults bool
			got, cancelled := cancelledNativeImageObservation(ctx, page, cursor, tc.hadResults, observeErr, func(hadResults bool) wire.ImageReply {
				cleanupCalls++
				carriedResults = hadResults
				return imageFailure(wire.ReplyOutcomeCancelled, "caller")
			})
			if carriedResults != tc.wantResults {
				t.Fatalf("cleanup got earlier/current results=%v, want %v", carriedResults, tc.wantResults)
			}
			switch {
			case tc.wantPreserved:
				if !cancelled || got.Outcome != wire.ReplyOutcomeUnavailable || got.Reason != engineStopUnconfirmed ||
					got.Host != end.Host || got.Model != end.Model || cleanupCalls != 0 {
					t.Fatalf("the received end was not preserved: %+v, cancelled=%v, cleanup=%d", got, cancelled, cleanupCalls)
				}
			case tc.active:
				if cancelled || cleanupCalls != 0 {
					t.Fatalf("ordinary Observe was intercepted: cancelled=%v, cleanup=%d", cancelled, cleanupCalls)
				}
			default:
				if !cancelled || got.Outcome != wire.ReplyOutcomeCancelled || got.Reason != "caller" || cleanupCalls != 1 {
					t.Fatalf("cleanup changed after an unverified end: %+v, cancelled=%v, cleanup=%d", got, cancelled, cleanupCalls)
				}
			}
		})
	}
}

func TestNativeImageCancellationRequiresAnOutputFreeMatchedEnd(t *testing.T) {
	unavailable := wire.ReplyOutcomeUnavailable
	ended := wire.Cancellation{Outcome: wire.CancelOutcomeEnded, ReplyOutcome: &unavailable}
	noProof := wire.Cancellation{Outcome: wire.CancelOutcomeUnavailable}
	for _, tc := range []struct {
		name        string
		cancel      wire.Cancellation
		jobReadback bool
		cancelled   bool
		flagged     bool
		earlier     bool
		resultPage  bool
		samePage    bool
		lost        bool
		readError   bool
		wantEnded   bool
		wantExact   bool
	}{
		{name: "ordinary ended", cancel: ended, wantEnded: true},
		{name: "unavailable with ordinary end", cancel: noProof},
		{name: "ended with no retained reply", cancel: ended, lost: true},
		{name: "unconfirmed end", cancel: noProof, flagged: true, wantExact: true},
		{name: "confirmed retained Job end", jobReadback: true, cancelled: true, wantEnded: true},
		{name: "missing retained Job end", jobReadback: true, cancelled: true, lost: true},
		{name: "retained Job read transport error", jobReadback: true, cancelled: true, readError: true},
		{name: "ordinary relay without a Cancel acknowledgement", cancel: noProof, cancelled: true},
		{name: "cancelled end with the unconfirmed reason", jobReadback: true, cancelled: true, flagged: true},
		{name: "confirmed end after a result", jobReadback: true, cancelled: true, samePage: true},
		{name: "results before cleanup", cancel: noProof, flagged: true, earlier: true},
		{name: "result in an earlier retained page", cancel: noProof, flagged: true, resultPage: true},
		{name: "result in terminal page", cancel: noProof, flagged: true, samePage: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reason := "native:unreachable"
			if tc.flagged {
				reason = engineStopUnconfirmed
			}
			outcome := wire.ReplyOutcomeUnavailable
			if tc.cancelled {
				outcome = wire.ReplyOutcomeCancelled
				if !tc.flagged {
					reason = "caller"
				}
			}
			acknowledgement := &tc.cancel
			if tc.jobReadback {
				acknowledgement = nil
			}
			const handle = "fixture-op"
			const cursor = 17
			calls := 0
			err := nativeImageCancellationEnd(t.Context(), acknowledgement, handle, cursor, tc.earlier, func(operation string, from, _, _, wait int64) (wire.DeltaPage, error) {
				calls++
				if operation != handle || from != cursor || wait != 0 || calls != 1 {
					t.Fatalf("unexpected retained read %q %d wait=%d calls=%d", operation, from, wait, calls)
				}
				if tc.readError {
					return wire.DeltaPage{}, errors.New("retained image transport ended")
				}
				if tc.lost {
					return wire.DeltaPage{Outcome: wire.PageOutcomePage, Next: from}, nil
				}
				var deltas []wire.Delta
				if tc.resultPage || tc.samePage {
					deltas = append(deltas, wire.Delta{Sequence: from, Kind: wire.DeltaKindImageResult, ImageResult: &wire.ImageResult{}})
				}
				if !tc.resultPage {
					deltas = append(deltas, wire.Delta{Sequence: from + int64(len(deltas)), Kind: wire.DeltaKindEnd, ImageEnd: &wire.ImageReply{
						Outcome: outcome, Reason: reason,
					}})
				}
				return wire.DeltaPage{Outcome: wire.PageOutcomePage, AtEnd: !tc.resultPage, Next: from + int64(len(deltas)), Deltas: deltas}, nil
			})
			if (err == nil) != tc.wantEnded || errors.Is(err, errNativeImageStopUnconfirmed) != tc.wantExact {
				t.Fatalf("cancel handling %v, want ordinary ended=%v, exact stop=%v", err, tc.wantEnded, tc.wantExact)
			}
			if tc.earlier && calls != 0 || !tc.earlier && calls != 1 {
				t.Fatalf("retained reads %d, earlier results=%v", calls, tc.earlier)
			}
		})
	}
}
