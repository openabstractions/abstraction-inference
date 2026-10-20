package inference

import router "github.com/openabstractions/abstraction-router/go"

// whisperCPPAudioBytes is the most a whisper.cpp server takes in one
// recording, the engine's own limit.
const whisperCPPAudioBytes = 16 << 20

// whisper.cpp's /inference route takes a WAV recording, names no model and
// asks word timestamps with token_timestamps.
func init() {
	registerTranscriptionWire([]string{router.WireWhisperInference}, transcriptionWire{kind: "whispercpp", wavOnly: true,
		maxAudio: whisperCPPAudioBytes, omitModel: true, tokenTimestamps: true})
}
