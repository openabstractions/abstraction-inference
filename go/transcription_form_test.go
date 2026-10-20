package inference

import (
	"context"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestTranscriptionFormFieldsPerWire pins the multipart form each HTTP
// transcription wire receives: its fields, their order and their values.
func TestTranscriptionFormFieldsPerWire(t *testing.T) {
	cases := []struct {
		routerWire, chat string
		want             []string
	}{
		{router.WireOpenAICompatible, "/v1/chat/completions", []string{"file=audio.wav", "response_format=verbose_json", "model=m",
			"language=lv", "timestamp_granularities[]=segment", "timestamp_granularities[]=word"}},
		{router.WireWhisperInference, "/inference", []string{"file=audio.wav", "response_format=verbose_json",
			"language=lv", "timestamp_granularities[]=segment", "timestamp_granularities[]=word", "token_timestamps=true"}},
	}
	for _, c := range cases {
		t.Run(c.routerWire, func(t *testing.T) {
			var got []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
				if err != nil {
					t.Error(err)
					return
				}
				reader := multipart.NewReader(r.Body, params["boundary"])
				for {
					part, err := reader.NextPart()
					if err != nil {
						break
					}
					value, _ := io.ReadAll(part)
					if part.FileName() != "" {
						got = append(got, part.FormName()+"="+part.FileName())
					} else {
						got = append(got, part.FormName()+"="+string(value))
					}
				}
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, `{"text":"ok","segments":[]}`)
			}))
			defer server.Close()
			host := &router.Host{Name: "h", Wire: c.routerWire, Base: server.URL, Chat: c.chat, Profiles: []string{router.ProfileTranscription}}
			input := wire.TranscriptionRequest{MediaType: "audio/wav", Language: "lv", Timestamps: wire.TimestampModeSegmentAndWord}
			runTranscriptionHTTP(context.Background(), server.Client(), host, "m", transcriptionAdapterFor(host), input, wavFixture(), nil, nil, func(wire.TranscriptSegment) {})
			if !slices.Equal(got, c.want) {
				t.Fatalf("form %q, want %q", got, c.want)
			}
		})
	}
}
