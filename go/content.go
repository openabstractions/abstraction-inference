package inference

import (
	"context"
	"crypto/sha256"
	"net/http"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

const chatImageReadForbidden = "content:read:forbidden"

// imagesOverflow is a request whose images together pass MaxVisionBytes. It
// reads as a context overflow, since a shorter conversation holds fewer.
const imagesOverflow = overflowReasonPrefix + "0:0"

// imageTooLarge is one image over MaxImageBytes.
const imageTooLarge = "content:too-large"

// resolveImages resolves every distinct digest once. Request parts remain
// references; only the private adapter input carries bytes.
func (p *Provider) resolveImages(ctx context.Context, subject Subject, req wire.Request) (map[string][]byte, wire.StartOutcome, string) {
	var images map[string][]byte
	var total int64
	for _, message := range req.Messages {
		for _, part := range message.Parts {
			if part.Kind != wire.PartKindImage {
				continue
			}
			if data, ok := images[part.Digest]; ok {
				if http.DetectContentType(data) != part.MediaType {
					return nil, wire.StartOutcomeInvalid, "content:media-type"
				}
				if int64(len(data)) > p.cfg.MaxVisionBytes-total {
					return nil, wire.StartOutcomeInvalid, imagesOverflow
				}
				total += int64(len(data))
				continue
			}
			if p.cfg.ResolveContent == nil {
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			}
			remaining := p.cfg.MaxVisionBytes - total
			if remaining <= 0 {
				return nil, wire.StartOutcomeInvalid, imagesOverflow
			}
			// Past limit, the image is over its own bound or the request over
			// the total.
			limit, tooLarge := p.cfg.MaxImageBytes, imageTooLarge
			if remaining < limit {
				limit, tooLarge = remaining, imagesOverflow
			}
			data, outcome := p.cfg.ResolveContent(WithInputProfile(ctx, InputImage), subject, part.Digest, limit)
			if ctx.Err() != nil {
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			}
			switch outcome {
			case ContentResolved:
				if int64(len(data)) > limit {
					return nil, wire.StartOutcomeInvalid, tooLarge
				}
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
				images[part.Digest] = append([]byte(nil), data...)
				total += int64(len(data))
			case ContentUnknown:
				return nil, wire.StartOutcomeInvalid, "content:unknown"
			case ContentForbidden:
				return nil, wire.StartOutcomeForbidden, chatImageReadForbidden
			case ContentTooLarge:
				return nil, wire.StartOutcomeInvalid, tooLarge
			case ContentUnavailable:
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			default:
				return nil, wire.StartOutcomeUnavailable, "content:unavailable"
			}
		}
	}
	return images, 0, ""
}
