package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/inputprofile"
)

func audioType(data []byte) string {
	switch {
	case len(data) >= 12 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WAVE":
		return "audio/wav"
	case len(data) >= 3 && (string(data[:3]) == "ID3" || data[0] == 0xff && data[1]&0xe0 == 0xe0):
		return "audio/mpeg"
	case len(data) >= 12 && string(data[4:8]) == "ftyp":
		return "audio/mp4"
	case len(data) >= 4 && bytes.Equal(data[:4], []byte{0x1a, 0x45, 0xdf, 0xa3}):
		return "audio/webm"
	case len(data) >= 4 && string(data[:4]) == "OggS":
		return "audio/ogg"
	case len(data) >= 4 && string(data[:4]) == "fLaC":
		return "audio/flac"
	}
	return ""
}

// transcriptionStoreFailure answers a recording the store did not take.
// reason is the refusal's reason for ContentForbidden.
func (w *Window) transcriptionStoreFailure(rw http.ResponseWriter, b Bound, model string, outcome inference.ContentOutcome, reason string) {
	s := b.Subject()
	switch outcome {
	case inference.ContentForbidden:
		w.record(inference.Record{Profile: "transcription", Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "forbidden", Reason: storeRefusedReason})
		refusalOf("forbidden", reason).write(rw)
	case inference.ContentUnknown:
		w.transcriptionBadRequest(rw, b, model, "media_type")
	case inference.ContentTooLarge:
		w.record(inference.Record{Profile: "transcription", Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "invalid", Reason: "content:too-large"})
		writeError(rw, http.StatusBadRequest, "invalid", "audio is too large")
	default:
		w.record(inference.Record{Profile: "transcription", Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "unavailable", Reason: "content:write"})
		writeError(rw, http.StatusServiceUnavailable, "unavailable", "content store is unavailable")
	}
}

func (w *Window) transcriptionBadRequest(rw http.ResponseWriter, b Bound, model, reason string) {
	s := b.Subject()
	w.record(inference.Record{Profile: "transcription", Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "invalid", Reason: reason})
	writeError(rw, http.StatusBadRequest, "invalid", reason)
}

// openAITranscription translates a multipart upload into a digest
// reference, stores it under the original caller's content.write policy, and
// then starts transcription. The recording is stored as it arrives; the
// host's own limits on its size pass through. Start independently requires
// content.read.
func (w *Window) openAITranscription(rw http.ResponseWriter, r *http.Request, b Bound, grant Grant) {
	form, failed := w.readForm(rw, r, b, map[string]string{"file": inputprofile.Audio})
	if failed != nil {
		switch {
		case w.answerForm(rw, r, failed):
		case failed.field != "":
			w.transcriptionBadRequest(rw, b, "", failed.field)
		default:
			w.transcriptionStoreFailure(rw, b, "", failed.stored, failed.reason)
		}
		return
	}
	defer form.release()
	fields := form.fields
	model := first(fields["model"])
	file := form.files["file"]
	if file == nil || file.size == 0 || model == "" {
		w.transcriptionBadRequest(rw, b, model, "file")
		return
	}
	mediaType := audioType(file.head)
	if mediaType == "" {
		w.transcriptionBadRequest(rw, b, model, "media_type")
		return
	}
	format := first(fields["response_format"])
	if format == "" {
		format = "json"
	}
	switch format {
	case "json", "verbose_json", "text", "srt", "vtt":
	default:
		w.transcriptionBadRequest(rw, b, model, "response_format")
		return
	}
	mode := wire.TimestampModeSegment
	if values := fields["timestamp_granularities[]"]; len(values) > 0 {
		segment, word := false, false
		for _, value := range values {
			segment, word = segment || value == "segment", word || value == "word"
			if value != "segment" && value != "word" {
				w.transcriptionBadRequest(rw, b, model, "timestamp_granularities")
				return
			}
		}
		switch {
		case segment && word:
			mode = wire.TimestampModeSegmentAndWord
		case word && (format == "srt" || format == "vtt"):
			// Subtitles are cues of segments.
			mode = wire.TimestampModeSegmentAndWord
		case word:
			mode = wire.TimestampModeWord
		}
	}
	if err := b.Recheck(); err != nil {
		s := b.Subject()
		w.record(inference.Record{Profile: "transcription", Rung: b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "forbidden", Reason: "binding:" + BindingWord(err)})
		writeError(rw, http.StatusForbidden, "forbidden", "the connection no longer answers for the program that opened it")
		return
	}
	req := wire.TranscriptionRequest{Model: model, AudioDigest: file.digest, MediaType: mediaType, Language: first(fields["language"]), Timestamps: mode}
	if grant.Credential != "" {
		req.Guarantees, req.Credential = []wire.RequestGuarantee{wire.RequestGuaranteeHostedAllowed}, grant.Credential
	} else {
		req.Guarantees = []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}
	}
	transcriber := w.cfg.Chat.(Transcriber)
	// A recording read whole is stored inside the start's hold: a store
	// refused for want of input:audio holds for its question like a refused
	// start.
	a, stored := w.startStored(r, routed(r.Context(), b), b, model, "transcription", w.storeForm(b, form, "file"), func(ctx context.Context) wire.Admission {
		return transcriber.StartTranscription(ctx, b.Subject(), req)
	})
	if stored != inference.ContentResolved {
		w.transcriptionStoreFailure(rw, b, model, stored, a.Reason)
		return
	}
	if a.Outcome != wire.StartOutcomeAccepted {
		refusalOf(a.Outcome.String(), a.Reason).write(rw)
		return
	}
	var units []wire.TranscriptSegment
	var end *wire.TranscriptionReply
	for cursor := int64(0); end == nil; {
		page := transcriber.ObserveTranscription(r.Context(), b.Subject(), a.Operation, cursor, 256, 65536, 25000)
		if r.Context().Err() != nil {
			transcriber.CancelTranscription(r.Context(), b.Subject(), a.Operation)
			return
		}
		if page.Outcome != wire.PageOutcomePage {
			transcriber.CancelTranscription(r.Context(), b.Subject(), a.Operation)
			writeError(rw, http.StatusServiceUnavailable, "unavailable", "observe: "+page.Outcome.String())
			return
		}
		for _, d := range page.Deltas {
			if d.Kind == wire.DeltaKindSegment && d.Segment != nil {
				units = append(units, *d.Segment)
			}
			if d.Kind == wire.DeltaKindEnd {
				end = d.TranscriptionEnd
			}
		}
		cursor = page.Next
	}
	if end == nil || end.Outcome != wire.ReplyOutcomeCompleted {
		outcome, reason := "unavailable", "malformed terminal reply"
		if end != nil {
			outcome, reason = end.Outcome.String(), end.Reason
		}
		refusalOf(outcome, reason).write(rw)
		return
	}
	var text strings.Builder
	for _, unit := range units {
		if unit.Kind == wire.TranscriptUnitKindSegment {
			//unchecked: strings.Builder.WriteString never returns a non-nil error
			text.WriteString(unit.Text)
		}
	}
	switch format {
	case "text", "srt", "vtt":
		body, contentType := text.String(), "text/plain; charset=utf-8"
		if format != "text" {
			body = subtitles(format, units)
		}
		if format == "vtt" {
			contentType = "text/vtt; charset=utf-8"
		}
		rw.Header().Set("Content-Type", contentType)
		//unchecked: terminal write of the response; headers and status are already committed and this package has no logger to report a write failure to
		_, _ = io.WriteString(rw, body)
		return
	}
	out := map[string]any{"text": text.String()}
	if format == "verbose_json" {
		out["language"], out["duration"] = end.Language, float64(end.DurationMs)/1000
		segments := make([]map[string]any, 0, len(units))
		words := make([]map[string]any, 0, len(units))
		for _, unit := range units {
			entry := map[string]any{"start": float64(unit.StartMs) / 1000, "end": float64(unit.EndMs) / 1000}
			if unit.Kind == wire.TranscriptUnitKindWord {
				entry["word"] = unit.Text
				words = append(words, entry)
			} else {
				entry["id"], entry["text"] = unit.Index, unit.Text
				segments = append(segments, entry)
			}
		}
		out["segments"], out["words"] = segments, words
	}
	rw.Header().Set("Content-Type", "application/json")
	//unchecked: terminal write of the response; headers and status are already committed and this package has no logger to report a write failure to (matches writeError and the other Encode calls in this package)
	_ = json.NewEncoder(rw).Encode(out)
}

// subtitles renders the segments of a transcript as SubRip (srt) or WebVTT
// (vtt) cues, numbered from 1 in transcript order.
func subtitles(format string, units []wire.TranscriptSegment) string {
	var out strings.Builder
	separator := ","
	if format == "vtt" {
		separator = "."
		//unchecked: strings.Builder.WriteString never returns a non-nil error
		out.WriteString("WEBVTT\n\n")
	}
	stamp := func(ms int64) string {
		ms = max(ms, 0)
		return fmt.Sprintf("%02d:%02d:%02d%s%03d", ms/3600000, ms/60000%60, ms/1000%60, separator, ms%1000)
	}
	cue := 0
	for _, unit := range units {
		if unit.Kind != wire.TranscriptUnitKindSegment {
			continue
		}
		cue++
		//unchecked: fmt.Fprintf into a strings.Builder never fails
		fmt.Fprintf(&out, "%d\n%s --> %s\n%s\n\n", cue, stamp(unit.StartMs), stamp(unit.EndMs), strings.TrimSpace(unit.Text))
	}
	return out.String()
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}
