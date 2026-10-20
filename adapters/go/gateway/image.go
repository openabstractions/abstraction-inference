package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/inputprofile"
	digestfmt "github.com/openabstractions/abstraction-storage/go/digest"
)

type oaiImageRequest struct {
	Model          string `json:"model"`
	Prompt         string `json:"prompt"`
	N              int64  `json:"n"`
	Size           string `json:"size"`
	ResponseFormat string `json:"response_format"`
}

func imageDefaults(model, prompt, size string, count int64, grant Grant) wire.ImageRequest {
	if size == "" {
		size = "1024x1024"
	}
	if count == 0 {
		count = 1
	}
	req := wire.ImageRequest{Model: model, Mode: wire.ImageModeGenerate, Prompt: prompt, Size: size, Count: count, Extensions: map[string]string{}}
	if grant.Credential != "" {
		req.Guarantees, req.Credential = []wire.RequestGuarantee{wire.RequestGuaranteeHostedAllowed}, grant.Credential
	} else {
		req.Guarantees = []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}
	}
	return req
}

func (w *Window) openAIImageGeneration(rw http.ResponseWriter, r *http.Request, b Bound, grant Grant) {
	var input oaiImageRequest
	if !w.readBody(rw, r, b, &input) {
		return
	}
	if input.ResponseFormat != "" && input.ResponseFormat != "b64_json" {
		w.badRequest(rw, b, input.Model, errField("response_format"))
		return
	}
	w.finishOpenAIImage(rw, r, b, imageDefaults(input.Model, input.Prompt, input.Size, input.N, grant), nil)
}

func gatewayImageMedia(data []byte) string {
	media := http.DetectContentType(data)
	if media == "image/png" || media == "image/jpeg" || media == "image/webp" {
		return media
	}
	return ""
}

func gatewayDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return digestfmt.Hex(sum[:])
}

// uploadFailure answers an upload the store did not take (uploadRefusal).
func (w *Window) uploadFailure(rw http.ResponseWriter, b Bound, profile, model string, outcome inference.ContentOutcome, reason string) {
	w.uploadRefusal(b, profile, model, outcome, reason).write(rw)
}

// uploadRefusal records and returns the answer to an upload the store did not
// take. reason is the refusal's reason for ContentForbidden:
// content:write:forbidden and the questions still pending (INF-W11).
func (w *Window) uploadRefusal(b Bound, profile, model string, outcome inference.ContentOutcome, reason string) refusal {
	s := b.Subject()
	switch outcome {
	case inference.ContentForbidden:
		w.record(inference.Record{Profile: profile, Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "forbidden", Reason: storeRefusedReason})
		return refusalOf("forbidden", reason)
	case inference.ContentTooLarge, inference.ContentUnknown:
		w.record(inference.Record{Profile: profile, Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "invalid", Reason: "content:invalid"})
		return refusal{status: http.StatusBadRequest, code: "invalid", message: "image content is invalid or too large"}
	default:
		w.record(inference.Record{Profile: profile, Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "unavailable", Reason: "content:write"})
		return refusal{status: http.StatusServiceUnavailable, code: "unavailable", message: "content store is unavailable"}
	}
}

// openAIImageEdit stores the picture and its mask as they arrive and starts
// the edit. The host's own limits on their size pass through.
func (w *Window) openAIImageEdit(rw http.ResponseWriter, r *http.Request, b Bound, grant Grant) {
	form, failed := w.readForm(rw, r, b, map[string]string{"image": inputprofile.Image, "mask": inputprofile.Image})
	if failed != nil {
		switch {
		case w.answerForm(rw, r, failed):
		case failed.field != "":
			w.badRequest(rw, b, "", errField(failed.field))
		default:
			w.uploadFailure(rw, b, "image", "", failed.stored, failed.reason)
		}
		return
	}
	defer form.release()
	model := form.field("model")
	count := int64(1)
	if n := form.field("n"); n != "" {
		var parseErr error
		count, parseErr = strconv.ParseInt(n, 10, 64)
		if parseErr != nil {
			w.badRequest(rw, b, model, errField("n"))
			return
		}
	}
	image, mask := form.files["image"], form.files["mask"]
	if image == nil || image.size == 0 || model == "" || form.field("prompt") == "" {
		w.badRequest(rw, b, model, errField("image"))
		return
	}
	if err := b.Recheck(); err != nil {
		writeError(rw, http.StatusForbidden, "forbidden", "the connection no longer answers for the program that opened it")
		return
	}
	imageMedia := gatewayImageMedia(image.head)
	if imageMedia == "" {
		w.uploadFailure(rw, b, "image", model, inference.ContentUnknown, "")
		return
	}
	req := imageDefaults(model, form.field("prompt"), form.field("size"), count, grant)
	req.Mode, req.ImageDigest, req.ImageMediaType = wire.ImageModeEdit, image.digest, imageMedia
	if mask != nil && mask.size > 0 {
		maskMedia := gatewayImageMedia(mask.head)
		if maskMedia == "" {
			w.uploadFailure(rw, b, "image", model, inference.ContentUnknown, "")
			return
		}
		if maskMedia != "image/png" {
			w.badRequest(rw, b, model, errField("mask"))
			return
		}
		req.MaskDigest, req.MaskMediaType = mask.digest, maskMedia
	}
	// Uploads read whole are stored inside the start's hold: a store refused
	// for want of input:image holds for its question like a refused start.
	w.finishOpenAIImage(rw, r, b, req, w.storeForm(b, form, "image", "mask"))
}

// finishOpenAIImage stores the request's uploads through store, when it is
// not nil, and admits and answers the request, all within one hold.
func (w *Window) finishOpenAIImage(rw http.ResponseWriter, r *http.Request, b Bound, req wire.ImageRequest, store func(context.Context) inference.ContentOutcome) {
	provider := w.cfg.Chat.(ImageGenerator)
	ctx := inference.WithLocalImageDelivery(routed(r.Context(), b))
	admission, stored := w.startStored(r, ctx, b, req.Model, "image", store, func(ctx context.Context) wire.Admission {
		return provider.StartImage(ctx, b.Subject(), req)
	})
	if stored != inference.ContentResolved {
		w.uploadFailure(rw, b, "image", req.Model, stored, admission.Reason)
		return
	}
	if admission.Outcome != wire.StartOutcomeAccepted {
		refusalOf(admission.Outcome.String(), admission.Reason).write(rw)
		return
	}
	var deliveries []wire.Delivery
	var end *wire.ImageReply
	for cursor := int64(0); end == nil; {
		page := provider.ObserveImage(r.Context(), b.Subject(), admission.Operation, cursor, 256, 65536, 25000)
		if r.Context().Err() != nil {
			provider.CancelImage(r.Context(), b.Subject(), admission.Operation)
			return
		}
		if page.Outcome != wire.PageOutcomePage {
			provider.CancelImage(r.Context(), b.Subject(), admission.Operation)
			writeError(rw, http.StatusServiceUnavailable, "unavailable", "observe: "+page.Outcome.String())
			return
		}
		for _, delta := range page.Deltas {
			if delta.ImageResult != nil {
				deliveries = append(deliveries, delta.ImageResult.Delivery)
			}
			if delta.ImageEnd != nil {
				end = delta.ImageEnd
			}
		}
		if page.AtEnd && end == nil {
			writeError(rw, http.StatusServiceUnavailable, "unavailable", "observe: missing terminal reply")
			return
		}
		cursor = page.Next
	}
	if end.Outcome != wire.ReplyOutcomeCompleted || len(deliveries) != len(end.Deliveries) {
		refusalOf(end.Outcome.String(), end.Reason).write(rw)
		return
	}
	data := make([]map[string]string, 0, len(deliveries))
	for _, delivery := range deliveries {
		if delivery.Location != "local" {
			writeError(rw, http.StatusServiceUnavailable, "unavailable", "generated image is not locally readable")
			return
		}
		bytes, outcome := w.cfg.ReadContent(r.Context(), b.Subject(), delivery.Digest, delivery.Size)
		if outcome != inference.ContentResolved || int64(len(bytes)) != delivery.Size {
			writeError(rw, http.StatusForbidden, "forbidden", "generated image is not readable")
			return
		}
		data = append(data, map[string]string{"b64_json": base64.StdEncoding.EncodeToString(bytes)})
	}
	rw.Header().Set("Content-Type", "application/json")
	//unchecked: terminal write of the response; headers and status are already committed and this package has no logger to report a write failure to (matches writeError and the other Encode calls in this package)
	_ = json.NewEncoder(rw).Encode(map[string]any{"data": data})
}
