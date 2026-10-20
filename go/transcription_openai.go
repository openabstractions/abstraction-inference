package inference

import router "github.com/openabstractions/abstraction-router/go"

// An OpenAI-compatible transcription route takes the shared multipart form.
func init() {
	registerTranscriptionWire([]string{"", router.WireOpenAICompatible}, transcriptionWire{kind: "openai", streams: true})
}
