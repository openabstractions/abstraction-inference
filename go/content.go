package inference

import (
	"context"
	"crypto/sha256"
	"net/http"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

const chatImageReadForbidden = "content:read:forbidden"

// imagesOverflow is a request whose images together pass the caller's
// share. It reads as a context overflow, since a shorter conversation holds
// fewer.
const imagesOverflow = overflowReasonPrefix + "0:0"

// imageTooLarge is one input past the caller's whole share, or past the
// host's own limit: a picture or a recording.
const imageTooLarge = "content:too-large"

// resolveImages resolves every distinct digest once, each charged to the
// caller's share before it is read. Request parts remain references; only
// the private adapter input carries bytes.
func (p *Provider) resolveImages(ctx context.Context, subject Subject, req wire.Request, charge *inputCharge) (map[string][]byte, wire.StartOutcome, string) {
	var images map[string][]byte
	for _, message := range req.Messages {
		for _, part := range message.Parts {
			if part.Kind != wire.PartKindImage {
				continue
			}
			if data, ok := images[part.Digest]; ok {
				if http.DetectContentType(data) != part.MediaType {
					return nil, wire.StartOutcomeInvalid, "content:media-type"
				}
				continue
			}
			if p.cfg.ResolveContent == nil {
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			}
			data, outcome := charge.resolve(ctx, p.cfg.ResolveContent, subject, InputImage, part.Digest, p.inputBound())
			if ctx.Err() != nil {
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			}
			if outcome, reason := charge.refusal(imagesOverflow); reason != "" {
				return nil, outcome, reason
			}
			switch outcome {
			case ContentResolved:
				sum := sha256.Sum256(data)
				if contentdigest.Hex(sum[:]) != part.Digest {
					return nil, wire.StartOutcomeInvalid, "content:digest"
				}
				if http.DetectContentType(data) != part.MediaType {
					return nil, wire.StartOutcomeInvalid, "content:media-type"
				}
				if images == nil {
					images = map[string][]byte{}
				}
				// The resolver's buffer is this request's own.
				images[part.Digest] = data
			case ContentUnknown:
				return nil, wire.StartOutcomeInvalid, "content:unknown"
			case ContentIsText:
				return nil, wire.StartOutcomeInvalid, "part:image"
			case ContentForbidden:
				return nil, wire.StartOutcomeForbidden, chatImageReadForbidden
			case ContentTooLarge:
				return nil, wire.StartOutcomeInvalid, imageTooLarge
			case ContentUnavailable:
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			default:
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			}
		}
	}
	return images, 0, ""
}
