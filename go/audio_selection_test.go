package inference

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// The person chose this model for the app's oa-transcription and oa-speech
// choosers; the fixture app declares both choosers.
const chosenAudioModel = "anthropic/claude-sonnet-5"

func declaredAudioPolicies(c *Config) {
	c.DeclaredChooser = func(_ context.Context, subject Subject, name, modality string) (bool, error) {
		return subject == caller && (name == "oa-transcription" && modality == router.ProfileTranscription ||
			name == "oa-speech" && modality == router.ProfileSpeech), nil
	}
	c.ResolveSelectionV2 = func(_ context.Context, subject Subject, name string) (wire.SelectionPolicyV2, bool, error) {
		if subject != caller || name != "oa-transcription" && name != "oa-speech" {
			return wire.SelectionPolicyV2{}, false, nil
		}
		return wire.SelectionPolicyV2{Name: name, Candidates: []wire.SelectionCandidateV2{{Model: chosenAudioModel, Placement: wire.CandidatePlacementHosted, Credential: "openrouter"}}}, true, nil
	}
}

// statesVoices makes the fixture server's aliases list voices.
func statesVoices(voices ...router.Voice) func(*Config) {
	return func(c *Config) {
		host := c.Router.Hosts()[0]
		host.ReportCapabilities(func(_ context.Context, names []string) map[string]*router.ModelCapabilities {
			out := map[string]*router.ModelCapabilities{}
			for _, name := range names {
				out[name] = &router.ModelCapabilities{Voices: voices}
			}
			return out
		})
		c.Router.Survey()
	}
}

func byPolicyTranscription(audio []byte) wire.TranscriptionRequest {
	return wire.TranscriptionRequest{AudioDigest: audioDigest(audio), MediaType: "audio/wav", Timestamps: wire.TimestampModeSegment, Guarantees: []wire.RequestGuarantee{}}
}

// A fixture app with an oa-transcription chooser transcribes through
// StartByPolicy on the model the person chose, and the admission and reply
// name what served (architect ruling 2026-11-28, adopters-declared-only,
// ruling 3).
func TestTranscriptionByPolicyRunsOnTheChosenModel(t *testing.T) {
	f, audio := transcriptionFixture(t, declaredAudioPolicies)
	a := f.provider.StartTranscriptionByPolicy(context.Background(), caller, "oa-transcription", byPolicyTranscription(audio))
	if a.Outcome != wire.StartOutcomeAccepted || a.Host != "openrouter" || a.Model != chosenAudioModel {
		t.Fatalf("admission %+v", a)
	}
	_, end := drainTranscription(t, f.provider, caller, a.Operation, 0)
	if end.Outcome != wire.ReplyOutcomeCompleted || end.Host != "openrouter" || end.Model != chosenAudioModel {
		t.Fatalf("end %+v", end)
	}
	posts := f.up.posts()
	if len(posts) != 1 || posts[0].path != "/api/v1/audio/transcriptions" || !strings.Contains(posts[0].body, chosenAudioModel) {
		t.Fatalf("posts %+v", posts)
	}
}

// An undeclared policy, a request naming a model and a request carrying its
// own credential each refuse before any route or spend.
func TestTranscriptionByPolicyRefusals(t *testing.T) {
	f, audio := transcriptionFixture(t, declaredAudioPolicies)
	ctx := context.Background()
	if a := f.provider.StartTranscriptionByPolicy(ctx, caller, "oa-speech", byPolicyTranscription(audio)); a.Outcome != wire.StartOutcomeInvalid || a.Reason != "selection:undeclared" {
		t.Fatalf("a speech chooser named for transcription: %+v", a)
	}
	if a := f.provider.StartTranscriptionByPolicy(ctx, caller, "oa-undeclared", byPolicyTranscription(audio)); a.Outcome != wire.StartOutcomeInvalid || a.Reason != "selection:undeclared" {
		t.Fatalf("undeclared policy: %+v", a)
	}
	named := byPolicyTranscription(audio)
	named.Model = chosenAudioModel
	if a := f.provider.StartTranscriptionByPolicy(ctx, caller, "oa-transcription", named); a.Outcome != wire.StartOutcomeInvalid || a.Reason != "model" {
		t.Fatalf("nonempty model: %+v", a)
	}
	placed := byPolicyTranscription(audio)
	placed.Credential = "openrouter"
	if a := f.provider.StartTranscriptionByPolicy(ctx, caller, "oa-transcription", placed); a.Outcome != wire.StartOutcomeInvalid || a.Reason != "selection:override" {
		t.Fatalf("own credential: %+v", a)
	}
	if posts := f.up.posts(); len(posts) != 0 {
		t.Fatalf("a refusal sent %+v", posts)
	}
	f.provider.cfg.DeclaredChooser = nil
	if a := f.provider.StartTranscriptionByPolicy(ctx, caller, "oa-transcription", byPolicyTranscription(audio)); a.Outcome != wire.StartOutcomeUnavailable || a.Reason != "selection:unavailable" {
		t.Fatalf("a runtime that cannot read declarations: %+v", a)
	}
}

func byPolicySpeech(voice string) wire.SpeechRequest {
	return wire.SpeechRequest{Voice: voice, Text: "hello", Format: wire.SpeechFormatWav, Guarantees: []wire.RequestGuarantee{}}
}

// An empty voice takes the chosen alias's first listed voice, and a voice
// the alias does not list refuses invalid with reason voice before spend.
func TestSpeechByPolicyTakesTheAliasVoice(t *testing.T) {
	store := &speechStore{}
	f := setup(t, router.WireOpenAICompatible, func(c *Config) {
		c.PrepareContentWrite = store.prepare
		declaredAudioPolicies(c)
		statesVoices(router.Voice{ID: "af_heart"}, router.Voice{ID: "bm_george"})(c)
	})
	ctx := context.Background()
	if a := f.provider.StartSpeechByPolicy(ctx, caller, "oa-speech", byPolicySpeech("alloy")); a.Outcome != wire.StartOutcomeInvalid || a.Reason != "voice" {
		t.Fatalf("a voice the alias lacks: %+v", a)
	}
	if posts := f.up.posts(); len(posts) != 0 {
		t.Fatalf("the voice refusal sent %+v", posts)
	}
	a := f.provider.StartSpeechByPolicy(ctx, caller, "oa-speech", byPolicySpeech(""))
	if a.Outcome != wire.StartOutcomeAccepted || a.Model != chosenAudioModel {
		t.Fatalf("admission %+v", a)
	}
	_, _, end := drainSpeech(t, f.provider, caller, a.Operation)
	if end.Outcome != wire.ReplyOutcomeCompleted || end.Host != "openrouter" || end.Model != chosenAudioModel {
		t.Fatalf("end %+v", end)
	}
	if posts := f.up.posts(); len(posts) != 1 || !strings.Contains(posts[0].body, `"voice":"af_heart"`) {
		t.Fatalf("posts %+v", posts)
	}
	named := byPolicySpeech("bm_george")
	named.Model = chosenAudioModel
	if a := f.provider.StartSpeechByPolicy(ctx, caller, "oa-speech", named); a.Outcome != wire.StartOutcomeInvalid || a.Reason != "model" {
		t.Fatalf("nonempty model: %+v", a)
	}
	if a := f.provider.StartSpeechByPolicy(ctx, caller, "oa-transcription", byPolicySpeech("")); a.Outcome != wire.StartOutcomeInvalid || a.Reason != "selection:undeclared" {
		t.Fatalf("a transcription chooser named for speech: %+v", a)
	}
}

// An alias that lists no voice lets an OpenAI-compatible server speak its
// default: the request carries no voice member.
func TestSpeechByPolicyAsksTheHostDefaultVoice(t *testing.T) {
	store := &speechStore{}
	f := setup(t, router.WireOpenAICompatible, func(c *Config) {
		c.PrepareContentWrite = store.prepare
		declaredAudioPolicies(c)
	})
	a := f.provider.StartSpeechByPolicy(context.Background(), caller, "oa-speech", byPolicySpeech(""))
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	if _, _, end := drainSpeech(t, f.provider, caller, a.Operation); end.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("end %+v", end)
	}
	if posts := f.up.posts(); len(posts) != 1 || strings.Contains(posts[0].body, `"voice"`) {
		t.Fatalf("posts %+v", posts)
	}
}

func TestAudioByPolicyLocalOnlyPreservesCandidateOrder(t *testing.T) {
	t.Run("declared", func(t *testing.T) {
		testAudioByPolicyLocalOnlyCandidateOrder(t, "oa-transcription", "oa-speech", true)
	})
	t.Run("unregistered", func(t *testing.T) {
		testAudioByPolicyLocalOnlyCandidateOrder(t, "oa-transcription-default", "oa-speech-default", false)
	})
}

func testAudioByPolicyLocalOnlyCandidateOrder(t *testing.T, transcription, speech string, registered bool) {
	t.Helper()
	var hostedRequests, hostedEffects, localEffects atomic.Int32
	hosted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hostedRequests.Add(1)
		if r.Method != http.MethodGet {
			hostedEffects.Add(1)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer hosted.Close()

	var localDown atomic.Bool
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/models":
			if localDown.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprint(w, `{"data":[{"id":"local-audio"}]}`)
		case "POST /v1/audio/transcriptions":
			localEffects.Add(1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"language":"en","duration":1,"segments":[{"start":0,"end":1,"text":"hello"}]}`)
		case "POST /v1/audio/speech":
			localEffects.Add(1)
			w.Header().Set("Content-Type", "audio/wav")
			_, _ = w.Write(wavFixture())
		default:
			http.NotFound(w, r)
		}
	}))
	defer local.Close()

	localCandidate := wire.SelectionCandidateV2{Model: "local-audio", Placement: wire.CandidatePlacementLocal}
	hostedCandidate := wire.SelectionCandidateV2{Model: "hosted-audio", Placement: wire.CandidatePlacementHosted, Credential: "cloudcred"}
	store := &speechStore{}
	var candidates []wire.SelectionCandidateV2
	f, audio := transcriptionFixture(t, func(c *Config) {
		c.Router = router.New(router.OpenAICompatible("local", local.URL, "/v1", nil),
			router.NewHosted("cloud", hosted.URL, router.WireOpenAICompatible, "cloudcred"))
		c.Router.UseCredentials(func(context.Context, string, string, string) (map[string]string, error) {
			return nil, nil
		})
		declaredAudioPolicies(c)
		declared := c.DeclaredChooser
		c.DeclaredChooser = func(ctx context.Context, subject Subject, name, profile string) (bool, error) {
			if !registered {
				t.Error("an exact generic name checked a declaration")
				return false, nil
			}
			if executionPlacementOf(ctx) != ExecutionLocal {
				t.Error("chooser resolution did not inherit local-only")
			}
			return declared(ctx, subject, name, profile)
		}
		c.ResolveSelectionV2 = func(ctx context.Context, subject Subject, name string) (wire.SelectionPolicyV2, bool, error) {
			if executionPlacementOf(ctx) != ExecutionLocal || subject != caller {
				t.Error("policy resolution lost the caller or local-only placement")
			}
			return wire.SelectionPolicyV2{Name: name, Candidates: candidates}, true, nil
		}
		c.Decide = func(ctx context.Context, _ Subject, action, resource string) (string, error) {
			if executionPlacementOf(ctx) != ExecutionLocal || (action == ActionComplete && resource != ResourceHost("local")) {
				t.Errorf("admission used placement %v and resource %q", executionPlacementOf(ctx), resource)
			}
			return "permitted", nil
		}
		c.PrepareContentWrite = store.prepare
	})
	ctx := t.Context()
	localOnly := []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}
	dictation := byPolicyTranscription(audio)
	dictation.Guarantees = localOnly
	synthesis := byPolicySpeech("")
	synthesis.Guarantees = localOnly
	start := func() []wire.Admission {
		return []wire.Admission{
			f.provider.StartTranscriptionByPolicy(ctx, caller, transcription, dictation),
			f.provider.StartSpeechByPolicy(ctx, caller, speech, synthesis),
		}
	}

	for _, policy := range [][]wire.SelectionCandidateV2{{hostedCandidate}, {hostedCandidate, localCandidate}} {
		candidates = policy
		for _, a := range start() {
			if a.Outcome != wire.StartOutcomeNoHost || a.Reason != "selection:placement" {
				t.Fatalf("hosted candidate in policy order %+v: %+v", policy, a)
			}
		}
	}
	if hostedRequests.Load() != 0 || localEffects.Load() != 0 {
		t.Fatal("a hosted-first refusal contacted the hosted server or ran the next local candidate")
	}

	candidates = []wire.SelectionCandidateV2{localCandidate}
	accepted := start()
	for _, a := range accepted {
		if a.Outcome != wire.StartOutcomeAccepted || a.Host != "local" || a.Model != localCandidate.Model {
			t.Fatalf("local admission: %+v", a)
		}
	}
	if _, end := drainTranscription(t, f.provider, caller, accepted[0].Operation, 0); end.Outcome != wire.ReplyOutcomeCompleted || end.Host != "local" {
		t.Fatalf("local transcription: %+v", end)
	}
	if _, _, end := drainSpeech(t, f.provider, caller, accepted[1].Operation); end.Outcome != wire.ReplyOutcomeCompleted || end.Host != "local" {
		t.Fatalf("local speech: %+v", end)
	}

	localDown.Store(true)
	candidates = []wire.SelectionCandidateV2{localCandidate, hostedCandidate}
	for _, a := range start() {
		if a.Outcome != wire.StartOutcomeNoHost || a.Reason != "selection:placement" {
			t.Fatalf("down local candidate followed by hosted: %+v", a)
		}
	}
	if localEffects.Load() != 2 || hostedEffects.Load() != 0 {
		t.Fatalf("actual requests: local %d, hosted %d", localEffects.Load(), hostedEffects.Load())
	}
}

func TestAudioByPolicyRejectsGuaranteeOverrides(t *testing.T) {
	f, audio := transcriptionFixture(t, func(c *Config) {
		declaredAudioPolicies(c)
		c.DeclaredChooser = func(context.Context, Subject, string, string) (bool, error) {
			t.Error("an override reached selection")
			return false, nil
		}
		c.ResolveSelectionV2 = func(context.Context, Subject, string) (wire.SelectionPolicyV2, bool, error) {
			t.Error("an override reached policy resolution")
			return wire.SelectionPolicyV2{}, false, nil
		}
	})
	localOnly := []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}
	for _, tc := range []struct {
		name       string
		guarantees []wire.RequestGuarantee
		credential string
		remote     bool
	}{
		{name: "unknown", guarantees: []wire.RequestGuarantee{"unknown@1"}},
		{name: "hosted", guarantees: []wire.RequestGuarantee{wire.RequestGuaranteeHostedAllowed}},
		{name: "additional guarantee", guarantees: []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly, wire.RequestGuaranteeHostedAllowed}},
		{name: "duplicate local-only", guarantees: []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly, wire.RequestGuaranteeLocalOnly}},
		{name: "credential", credential: "openrouter"},
		{name: "local-only with credential", guarantees: localOnly, credential: "openrouter"},
		{name: "remote context", guarantees: localOnly, remote: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.remote {
				ctx = WithExecutionPlacement(ctx, ExecutionRemote)
			}
			dictation := byPolicyTranscription(audio)
			dictation.Guarantees, dictation.Credential = tc.guarantees, tc.credential
			synthesis := byPolicySpeech("")
			synthesis.Guarantees, synthesis.Credential = tc.guarantees, tc.credential
			for _, a := range []wire.Admission{
				f.provider.StartTranscriptionByPolicy(ctx, caller, "oa-transcription", dictation),
				f.provider.StartSpeechByPolicy(ctx, caller, "oa-speech", synthesis),
				f.provider.StartTranscriptionByPolicy(ctx, caller, "oa-transcription-default", dictation),
				f.provider.StartSpeechByPolicy(ctx, caller, "oa-speech-default", synthesis),
			} {
				if a.Outcome != wire.StartOutcomeInvalid || a.Reason != "selection:override" {
					t.Fatalf("override admitted: %+v", a)
				}
			}
		})
	}
	if posts := f.up.posts(); len(posts) != 0 {
		t.Fatalf("override caused upstream requests: %+v", posts)
	}
}
