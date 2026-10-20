package inference

import (
	"context"
	"errors"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/mediationcontent"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// runNativeImage relays one image operation to the exact selected native
// provider. A lost Start reply is ambiguous: never retry or pick another host.
// Provider-local output digests are copied and verified before any caller-local
// delivery is emitted.
func (p *Provider) runNativeImage(ctx context.Context, op *operation, req wire.ImageRequest, inputs map[string]resolvedImageInput, commits []ContentCommitter) wire.ImageReply {
	transport, ok := op.host.NativeTransport()
	if !ok {
		return imageFailure(wire.ReplyOutcomeUnavailable, "native:transport")
	}
	for digest, input := range inputs {
		requestID := op.id + "-" + digest[7:19]
		if err := mediationcontent.Upload(ctx, transport, requestID, digest, input.mediaType, input.data, int64(len(input.data))); err != nil {
			if ctx.Err() != nil {
				return imageFailure(wire.ReplyOutcomeCancelled, "caller")
			}
			return imageFailure(wire.ReplyOutcomeUnavailable, "native:input")
		}
	}
	forwarded := req
	forwarded.Model = op.model
	forwarded.Credential = ""
	forwarded.Guarantees = localGuarantees(req.Guarantees)
	forwarded.Extensions, forwarded.RequiredExtensions = forwardedNativeExtensions(req.Extensions, req.RequiredExtensions, op.subject.Program)
	client := wire.NewImageClient(transport.WithContext(ctx))
	admission, err := client.Start(forwarded)
	if err != nil {
		if ctx.Err() != nil {
			return imageFailure(wire.ReplyOutcomeCancelled, "caller")
		}
		return imageFailure(wire.ReplyOutcomeUnavailable, "native:start_unknown")
	}
	if ctx.Err() != nil {
		if admission.Outcome == wire.StartOutcomeAccepted {
			return cancelNativeImageRun(op, transport, admission.Operation, 0, false)
		}
		return imageFailure(wire.ReplyOutcomeCancelled, "caller")
	}
	if admission.Outcome != wire.StartOutcomeAccepted {
		outcome := replyFromStart(admission.Outcome)
		if !outcome.Known() {
			outcome = wire.ReplyOutcomeUnavailable
		}
		return imageFailure(outcome, "native:"+admission.Reason)
	}
	cancelNative := func() { cancelAcceptedNativeImage(transport, admission.Operation) }
	var results []wire.ImageResult
	for cursor := int64(0); ; {
		page, err := client.Observe(admission.Operation, cursor, 256, 65536, remoteObserveWaitMS)
		if end, cancelled := cancelledNativeImageObservation(ctx, page, cursor, len(results) != 0, err, func(hadResults bool) wire.ImageReply {
			return cancelNativeImageRun(op, transport, admission.Operation, cursor, hadResults)
		}); cancelled {
			return end
		}
		if err != nil || page.Outcome != wire.PageOutcomePage {
			cancelNative()
			return imageFailure(wire.ReplyOutcomeUnavailable, "native:unreachable")
		}
		if reason := validateRemoteImagePage(page, cursor); reason != "" {
			cancelNative()
			return imageFailure(wire.ReplyOutcomeUnavailable, "native:invalid_page")
		}
		for _, delta := range page.Deltas {
			if reason := remoteImageDeltaShape(delta); reason != "" {
				cancelNative()
				return imageFailure(wire.ReplyOutcomeUnavailable, "native:invalid_page")
			}
			switch delta.Kind {
			case wire.DeltaKindImageProgress:
				progress := *delta.ImageProgress
				op.emit(wire.Delta{Kind: wire.DeltaKindImageProgress, ImageProgress: &progress}, p.cfg.Now())
			case wire.DeltaKindImageResult:
				result := *delta.ImageResult
				if int64(len(results)) >= req.Count || result.Index != int64(len(results)) || !contentdigest.Valid(result.Delivery.Digest) || !generatedInputMedia(result.Delivery.MediaType) || result.Delivery.Size < 1 || result.Delivery.Size > p.cfg.MaxGeneratedImageBytes || result.Delivery.Location != "local" {
					cancelNative()
					return imageFailure(wire.ReplyOutcomeUnavailable, "native:delivery")
				}
				results = append(results, result)
			case wire.DeltaKindEnd:
				end := *delta.ImageEnd
				if failure, ok := providerFailure(end, len(results) != 0); ok {
					return failure
				}
				if !validImageAccounting(end.Reason, end.Usage, end.Cost) {
					cancelNative()
					return imageFailure(wire.ReplyOutcomeUnavailable, "native:terminal")
				}
				if reason := validateRemoteImageTerminal(req, results, end); reason != "" {
					cancelNative()
					return imageFailure(wire.ReplyOutcomeUnavailable, "native:terminal")
				}
				if end.Outcome != wire.ReplyOutcomeCompleted {
					return end
				}
				outputs, reason := downloadNativeImages(ctx, transport, end.Deliveries, p.cfg.MaxGeneratedImageBytes, p.cfg.MaxImageOutputBytes)
				if reason == "native:content" && ctx.Err() != nil {
					return imageFailure(wire.ReplyOutcomeCancelled, "caller")
				}
				if reason != "" {
					return imageFailure(wire.ReplyOutcomeUnavailable, reason)
				}
				if ctx.Err() != nil {
					return imageFailure(wire.ReplyOutcomeCancelled, "caller")
				}
				return p.publishImages(ctx, op, req, imageBackendReply{outcome: end.Outcome, reason: end.Reason, images: outputs, usage: end.Usage, cost: end.Cost}, commits)
			}
		}
		if page.AtEnd {
			cancelNative()
			return imageFailure(wire.ReplyOutcomeUnavailable, "native:terminal")
		}
		if len(page.Deltas) == 0 && !waitImagePoll(ctx, minimumImagePollDelay) {
			return cancelNativeImageRun(op, transport, admission.Operation, cursor, len(results) != 0)
		}
		cursor = page.Next
	}
}

// cancelledNativeImageObservation keeps a terminal stop reply already received
// for the accepted operation when cancellation became visible during Observe.
func cancelledNativeImageObservation(ctx context.Context, page wire.DeltaPage, cursor int64, hadResults bool, observeErr error, cleanup func(bool) wire.ImageReply) (wire.ImageReply, bool) {
	if ctx.Err() == nil {
		return wire.ImageReply{}, false
	}
	if observeErr == nil && page.Outcome == wire.PageOutcomePage {
		valid := validateRemoteImagePage(page, cursor) == ""
		for _, delta := range page.Deltas {
			hadResults = hadResults || delta.ImageResult != nil || nativeImageEndHasOutput(delta.ImageEnd)
			valid = valid && remoteImageDeltaShape(delta) == ""
		}
		if valid && page.AtEnd && !hadResults && len(page.Deltas) != 0 {
			end := page.Deltas[len(page.Deltas)-1].ImageEnd
			if validNativeImageUnavailableEnd(end) && imageStopUnconfirmed(end.Outcome, end.Reason) {
				return *end, true
			}
		}
	}
	return cleanup(hadResults), true
}

func nativeImageEndHasOutput(end *wire.ImageReply) bool {
	return end != nil && (end.Images != 0 || len(end.Deliveries) != 0)
}

func validNativeImageUnavailableEnd(end *wire.ImageReply) bool {
	return end != nil && end.Outcome == wire.ReplyOutcomeUnavailable && !nativeImageEndHasOutput(end) &&
		validImageAccounting(end.Reason, end.Usage, end.Cost)
}

// cancelNativeImageRun observes the already admitted work after an unavailable
// Cancel. The wire's cancellation response carries no reason in that case;
// the same operation's retained end is the authority for the stop diagnosis.
func cancelNativeImageRun(op *operation, transport listen.FrameClient, operation string, cursor int64, hadResults bool) wire.ImageReply {
	ctx, done := upstreamCleanup(context.Background())
	defer done()
	err := nativeImageCancel(ctx, transport, operation, cursor, hadResults)
	switch {
	case err == nil:
		return imageFailure(wire.ReplyOutcomeCancelled, "caller")
	case errors.Is(err, errNativeImageStopUnconfirmed):
		return imageFailure(wire.ReplyOutcomeUnavailable, engineStopUnconfirmed)
	default:
		op.noteUnconfirmedStop()
		return imageFailure(wire.ReplyOutcomeUnavailable, "native:unreachable")
	}
}

var errNativeImageStopUnconfirmed = errors.New(engineStopUnconfirmed)

func nativeImageCancel(ctx context.Context, transport listen.FrameClient, operation string, cursor int64, hadResults bool) error {
	client := wire.NewImageClient(transport.WithContext(ctx))
	result, err := client.Cancel(operation)
	if err != nil || !nativeImageCancellationNeedsEnd(result) {
		return nativeCancelled(result, err)
	}
	ctx, done := context.WithTimeout(ctx, UpstreamCleanupBudget)
	defer done()
	return nativeImageCancellationEnd(ctx, &result, operation, cursor, hadResults, wire.NewImageClient(transport.WithContext(ctx)).Observe)
}

func nativeImageCancellationNeedsEnd(result wire.Cancellation) bool {
	return result.Outcome == wire.CancelOutcomeUnavailable ||
		result.Outcome == wire.CancelOutcomeEnded && result.ReplyOutcome != nil && *result.ReplyOutcome == wire.ReplyOutcomeUnavailable
}

// nativeImageCancellationEnd reads only retained deltas of the accepted
// handle. An ordinary unavailable terminal preserves an authenticated Ended
// acknowledgement. A nil acknowledgement means a waiting Job is reading on
// its own and can settle a retained, confirmed Cancelled end. A missing end
// stays unknown.
func nativeImageCancellationEnd(ctx context.Context, result *wire.Cancellation, operation string, cursor int64, hadResults bool, observe func(string, int64, int64, int64, int64) (wire.DeltaPage, error)) error {
	if !hadResults {
		gap := false
		for ctx.Err() == nil {
			page, err := observe(operation, cursor, 256, 65536, 0)
			if err != nil {
				return err
			}
			if page.Outcome == wire.PageOutcomeGap && page.Next > cursor {
				gap = true
				cursor = page.Next
				continue
			}
			if page.Outcome != wire.PageOutcomePage || validateRemoteImagePage(page, cursor) != "" {
				break
			}
			for _, delta := range page.Deltas {
				if remoteImageDeltaShape(delta) != "" || delta.Kind == wire.DeltaKindImageResult {
					return nativeCancelled(wire.Cancellation{Outcome: wire.CancelOutcomeUnavailable}, nil)
				}
				end := delta.ImageEnd
				if result == nil && !gap && end != nil && end.Outcome == wire.ReplyOutcomeCancelled &&
					end.Reason != engineStopUnconfirmed && !nativeImageEndHasOutput(end) &&
					validImageAccounting(end.Reason, end.Usage, end.Cost) {
					return nil
				}
				if validNativeImageUnavailableEnd(end) {
					if imageStopUnconfirmed(end.Outcome, end.Reason) {
						if !gap {
							return errNativeImageStopUnconfirmed
						}
					} else if result != nil && result.Outcome == wire.CancelOutcomeEnded {
						return nil
					}
				}
			}
			if page.AtEnd || page.Next <= cursor {
				break
			}
			cursor = page.Next
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nativeCancelled(wire.Cancellation{Outcome: wire.CancelOutcomeUnavailable}, nil)
}

func cancelAcceptedNativeImage(transport listen.FrameClient, operation string) {
	stop, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	_, _ = wire.NewImageClient(transport.WithContext(stop)).Cancel(operation)
}

func cancelledAfterNativeStart(ctx context.Context, admission wire.Admission, cancel func(string)) bool {
	if ctx.Err() == nil {
		return false
	}
	if admission.Outcome == wire.StartOutcomeAccepted {
		cancel(admission.Operation)
	}
	return true
}
