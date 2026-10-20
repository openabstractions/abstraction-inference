package inference

import router "github.com/openabstractions/abstraction-router/go"

// Deepgram's prerecorded route takes the recording as the request body.
func init() {
	registerTranscriptionWire([]string{router.WireDeepgramPrerecorded}, transcriptionWire{kind: "deepgram", streams: true, run: runDeepgram})
}
