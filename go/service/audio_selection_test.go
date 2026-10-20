package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// transcription@1 and speech@1 StartByPolicy cross the generated schema and
// dispatcher to the provider with the bound caller: the declaration check
// sees the calling program, an undeclared policy refuses invalid with reason
// selection:undeclared, and a nonempty model refuses with reason model, all
// before any route or spend. The local-only guarantee crosses both decoders.
func TestStartByPolicyOverNativeIPC(t *testing.T) {
	if programProofUnavailable() {
		t.Skip("Program proof unavailable")
	}
	cloud := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("upstream effect") }))
	defer cloud.Close()
	routes := router.New(router.NewHosted("cloud", cloud.URL, router.WireOpenAICompatible, "cloudcred"))
	var mu sync.Mutex
	var asked []string
	p, err := inference.New(inference.Config{Router: routes,
		DeclaredChooser: func(_ context.Context, subject inference.Subject, name, modality string) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			if subject.Account == "" || subject.Program == "" {
				t.Error("unbound caller")
			}
			asked = append(asked, modality+" "+name)
			return false, nil
		},
		ResolveSelectionV2: func(context.Context, inference.Subject, string) (wire.SelectionPolicyV2, bool, error) {
			t.Error("an undeclared policy was resolved")
			return wire.SelectionPolicyV2{}, false, nil
		},
		Decide: func(context.Context, inference.Subject, string, string) (string, error) {
			t.Error("admission")
			return "permitted", nil
		},
		Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
			t.Error("credential")
			return nil, "applied"
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	endpoint := endpointFor(t)
	h, err := Listen(endpoint, p)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.Serve(ctx) }()
	defer func() { stop(); <-done }()
	transport := listen.FrameClient{Endpoint: endpoint, Server: fixtureServer(endpoint), Timeout: 3 * time.Second}
	transcription := wire.NewTranscriptionClient(transport)
	speech := wire.NewSpeechClient(transport)

	audio := wire.TranscriptionRequest{AudioDigest: "sha256:" + strings.Repeat("ab", 32), MediaType: "audio/wav", Timestamps: wire.TimestampModeSegment, Guarantees: []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}}
	a, err := transcription.StartByPolicy("oa-transcription", audio)
	if err != nil || a.Outcome != wire.StartOutcomeInvalid || a.Reason != "selection:undeclared" {
		t.Fatalf("transcription: %+v %v", a, err)
	}
	said := wire.SpeechRequest{Text: "hello", Format: wire.SpeechFormatWav, Guarantees: []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}}
	a, err = speech.StartByPolicy("oa-speech", said)
	if err != nil || a.Outcome != wire.StartOutcomeInvalid || a.Reason != "selection:undeclared" {
		t.Fatalf("speech: %+v %v", a, err)
	}
	said.Model = "kokoro-v1"
	a, err = speech.StartByPolicy("oa-speech", said)
	if err != nil || a.Outcome != wire.StartOutcomeInvalid || a.Reason != "model" {
		t.Fatalf("speech naming a model: %+v %v", a, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(asked) != 2 || asked[0] != "transcription oa-transcription" || asked[1] != "speech oa-speech" {
		t.Fatalf("declaration checks %q", asked)
	}
}
