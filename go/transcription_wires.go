package inference

import (
	"context"
	"net/http"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// A transcriptionWire is how one HTTP transcription route takes a recording.
// Each wire's own file registers it.
type transcriptionWire struct {
	// kind is the wire's adapter name.
	kind string
	// wavOnly takes audio/wav alone.
	wavOnly bool
	// maxAudio is the most bytes one recording carries; zero is no bound.
	maxAudio int64
	// streams sends a stored recording as it is read.
	streams bool
	// omitModel sends no model field.
	omitModel bool
	// tokenTimestamps asks word timestamps with token_timestamps as well.
	tokenTimestamps bool
	// run sends the request itself; nil sends the shared multipart form.
	run func(ctx context.Context, client *http.Client, host *router.Host, model string, input wire.TranscriptionRequest, audio []byte, recording *streamedRecording, headers map[string]string, emit func(wire.TranscriptSegment)) wire.TranscriptionReply
}

// transcriptionWireOf holds the registered wires by router wire, and
// transcriptionKindOf by adapter name.
var (
	transcriptionWireOf = map[string]transcriptionWire{}
	transcriptionKindOf = map[string]transcriptionWire{}
)

func registerTranscriptionWire(routerWires []string, w transcriptionWire) {
	for _, name := range routerWires {
		transcriptionWireOf[name] = w
	}
	transcriptionKindOf[w.kind] = w
}
