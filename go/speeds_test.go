package inference

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/abstraction/inference/speeds"
	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	"github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	router "github.com/openabstractions/abstraction-router/go"
)

// onlySpeed waits, through Observe, for the provider's speed of modality.
func onlySpeed(t *testing.T, p *Provider, modality string) speeds.Speed {
	t.Helper()
	reader := p.Speeds().Speeds(t.Context(), true)
	version := ""
	for t.Context().Err() == nil {
		list, err := reader.List("", 64)
		if err != nil || list.Outcome != speeds.SpeedListOutcomeListed {
			t.Fatalf("list %+v %v", list, err)
		}
		for _, s := range list.Speeds {
			if s.Modality == modality {
				return s
			}
		}
		version = list.Version
		if _, err := reader.Observe(version, 30000); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatalf("no %s speed", modality)
	return speeds.Speed{}
}

func rateFor(s speeds.Speed, unit speeds.RateUnit, clock speeds.Clock) *speeds.Rate {
	for i := range s.Rates {
		if s.Rates[i].Unit == unit && s.Rates[i].Clock == clock {
			return &s.Rates[i]
		}
	}
	return nil
}

// A finished chat request yields its answer and prompt-reading rates on the
// runtime's clock, its engine's own prompt time as an engine claim, and its
// load time. The speed names the resources the engine's lease held.
func TestSpeedsChatTokensPerSecond(t *testing.T) {
	base := time.Now()
	now := base
	load := int64(3200)
	p := &Provider{ctx: context.Background(), speeds: NewSpeedBook(), cfg: Config{Now: func() time.Time { return now },
		WaitExecution: func(context.Context, *router.Host, string) ExecutionPreparation {
			now = base.Add(3200 * time.Millisecond)
			return ExecutionPreparation{Ready: true, Timing: PreparationTiming{LoadMS: &load, Load: "cold"}, Resources: []string{"card:0"}}
		}}}
	host := &router.Host{Name: "llama", Wire: router.WireOpenAICompatible, Engines: []router.Engine{{ID: "llama.cpp-vulkan", Version: "b13171"}}}
	op := newOperation("timed", caller, host, "qwen4-8b", "", 16, base)
	op.cancel = func() {}
	p.runs.Add(1)
	p.run(context.Background(), op, timingAdapter(func(ctx context.Context, s *stream) wire.Reply {
		generationSent(ctx)
		now = base.Add(3700 * time.Millisecond)
		s.part(0, wire.Part{Kind: wire.PartKindText, Text: "hi"})
		promptMS, promptN := 480.0, int64(1000)
		s.engine(&engineTimings{PromptMS: &promptMS, PromptN: &promptN})
		now = base.Add(5700 * time.Millisecond)
		return wire.Reply{Outcome: wire.ReplyOutcomeCompleted, Usage: wire.Usage{Input: 1000, Output: 90}}
	}), wire.Request{Messages: []wire.Message{{Parts: []wire.Part{{Text: "hello"}}}}}, nil, nil)
	s := onlySpeed(t, p, "chat")
	answer, reading, claim := rateFor(s, speeds.RateUnitOutputTokens, speeds.ClockRuntime), rateFor(s, speeds.RateUnitInputTokens, speeds.ClockRuntime), rateFor(s, speeds.RateUnitInputTokens, speeds.ClockEngine)
	if answer == nil || answer.Amount != 90 || answer.Ms != 2000 || reading == nil || reading.Amount != 1000 || reading.Ms != 500 || claim == nil || claim.Ms != 480 {
		t.Fatalf("rates %+v", s.Rates)
	}
	if s.LoadMs == nil || *s.LoadMs != 3200 || s.ServedBy.Engine != "llama.cpp-vulkan" || s.ServedBy.EngineVersion != "b13171" || s.Requests != 1 ||
		len(s.ServedBy.Resources) != 1 || s.ServedBy.Resources[0] != "card:0" {
		t.Fatalf("speed %+v", s)
	}
}

// A finished picture request yields pictures over the generation time,
// keyed by the size it asked for.
func TestSpeedsPictureSecondsAtSize(t *testing.T) {
	engine := &testImageEngine{result: ImageEngineReply{Outcome: wire.ReplyOutcomeCompleted, Images: []ImageOutput{{Data: pngOne, MediaType: "image/png"}}}}
	p, _ := imageEngineFixture(t, engine, "permitted")
	req := imageEngineRequest()
	req.Size = "1024x1024"
	a := p.StartImage(context.Background(), caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	if _, end := drainImage(t, p, caller, a.Operation); end.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("end %+v", end)
	}
	s := onlySpeed(t, p, "image")
	pictures := rateFor(s, speeds.RateUnitImages, speeds.ClockRuntime)
	if pictures == nil || pictures.Amount != 1 || pictures.Ms < 1 || s.Shape == nil || s.Shape.Width != 1024 || s.Shape.Height != 1024 {
		t.Fatalf("speed %+v", s)
	}
}

// A finished speech request yields the audio length it produced over the
// call, from the WAV header's byte rate.
func TestSpeedsSpeechRealTime(t *testing.T) {
	header := make([]byte, 44)
	copy(header, "RIFF\x00\x00\x00\x00WAVEfmt ")
	binary.LittleEndian.PutUint32(header[28:], 48000)
	audio := append(header, make([]byte, 96000)...)
	f := newEngineFixture(t, &fakeTranscriber{}, &fakeSpeaker{reply: SpeechEngineReply{Outcome: wire.ReplyOutcomeCompleted, Audio: audio}})
	a := f.provider.StartSpeech(context.Background(), caller, localSpeech(wire.SpeechFormatWav))
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	if _, _, end := drainSpeech(t, f.provider, caller, a.Operation); end.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("end %+v", end)
	}
	s := onlySpeed(t, f.provider, "speech")
	produced := rateFor(s, speeds.RateUnitAudioMs, speeds.ClockRuntime)
	if produced == nil || produced.Amount != 2000 || produced.Ms < 1 || s.FirstOutputMs == nil {
		t.Fatalf("speed %+v", s)
	}
}

// A finished video job yields its clip length over the attempt's time,
// keyed by the size it asked for.
func TestSpeedsVideoSecondsPerSecond(t *testing.T) {
	fake := &fakeVideoProvider{result: testWebM, media: "video/webm"}
	v := newVideoRuntime(t, serveFakeVideoProvider(t, fake), nil)
	image := jobwire.ImageRequest{Mode: jobwire.ModeGenerate, Model: testVideoModel, Prompt: "a shot", Size: "832x480", Count: 1,
		Extensions: map[string]string{}, Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeLocalOnly}}
	submission, accepted := v.submitJob(t, "video-speed", jobwire.Request{Profile: jobwire.ProfileVideo, DurationMs: 5000, Image: image})
	if accepted.Receipt == nil {
		t.Fatalf("submit %+v", accepted)
	}
	v.run(t)
	if final := v.waitVideo(t, submission.Identity); final.State != acceptance.WorkStateComplete {
		t.Fatalf("final %+v", final)
	}
	s := onlySpeed(t, v.execution.provider, "video")
	clip := rateFor(s, speeds.RateUnitVideoMs, speeds.ClockRuntime)
	if clip == nil || clip.Amount != 5000 || clip.Ms < 1 || s.Shape == nil || s.Shape.Width != 832 || s.Shape.Height != 480 {
		t.Fatalf("speed %+v", s)
	}
}

// loadingImageEngine loads its model for 4 s and generates for 2 s on the
// provider's clock, and reports the load.
type loadingImageEngine struct {
	testImageEngine
	advance func(time.Duration)
}

func (e *loadingImageEngine) Run(ctx context.Context, model string, req wire.ImageRequest, inputs map[string]ImageInput, progress func(int64, string)) ImageEngineReply {
	e.advance(4 * time.Second)
	ReportModelLoad(ctx, 4000)
	e.advance(2 * time.Second)
	return e.testImageEngine.Run(ctx, model, req, inputs, progress)
}

// A picture's time leaves out the model load its engine reported, and the
// load shows as the setup's last load.
func TestSpeedsPictureTimeLeavesOutTheLoad(t *testing.T) {
	var mu sync.Mutex
	now := time.Now()
	engine := &loadingImageEngine{testImageEngine: testImageEngine{result: ImageEngineReply{Outcome: wire.ReplyOutcomeCompleted, Images: []ImageOutput{{Data: pngOne, MediaType: "image/png"}}}},
		advance: func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }}
	p, _ := imageEngineFixture(t, engine, "permitted")
	p.cfg.Now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	req := imageEngineRequest()
	req.Size = "1024x1024"
	a := p.StartImage(context.Background(), caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	if _, end := drainImage(t, p, caller, a.Operation); end.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("end %+v", end)
	}
	s := onlySpeed(t, p, "image")
	pictures := rateFor(s, speeds.RateUnitImages, speeds.ClockRuntime)
	if pictures == nil || pictures.Ms != 2000 || s.LoadMs == nil || *s.LoadMs != 4000 {
		t.Fatalf("speed %+v", s)
	}
}

// One model name served from other bytes is another setup.
func TestSpeedsModelDigestSeparatesSetups(t *testing.T) {
	p := &Provider{ctx: context.Background(), speeds: NewSpeedBook(), cfg: Config{Now: time.Now}}
	for _, digest := range []string{"sha256:aaaa", "sha256:bbbb"} {
		host := &router.Host{Name: "llama", EngineObjects: []router.ModelObject{{Digest: digest, Engines: []router.ModelEngine{{Host: "llama", Model: "qwen4-8b", Engine: "llama.cpp"}}}}}
		r := Record{Profile: router.ProfileEmbed, Host: host.Name, Model: "qwen4-8b", Outcome: wire.ReplyOutcomeCompleted.String(), TokensIn: 500, WallMS: 100}
		r.setupOf(host)
		p.record(r)
	}
	list, _ := p.Speeds().Speeds(context.Background(), true).List("", 64)
	if len(list.Speeds) != 2 || list.Speeds[0].ModelDigest == list.Speeds[1].ModelDigest || list.Speeds[0].ModelDigest == "" {
		t.Fatalf("speeds %+v", list.Speeds)
	}
}

// Speeds kept by one provider are there for the next one on the same file,
// and a damaged file starts empty.
func TestSpeedsOutlastARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "speeds.json")
	p, err := New(Config{Router: router.New(), Decide: (&policy{}).decide, Apply: (&applier{}).apply, SpeedsPath: path})
	if err != nil {
		t.Fatal(err)
	}
	p.record(Record{Profile: router.ProfileEmbed, Host: "llama", Model: "nomic", Outcome: wire.ReplyOutcomeCompleted.String(), TokensIn: 500, WallMS: 100})
	p.Close()
	again, err := New(Config{Router: router.New(), Decide: (&policy{}).decide, Apply: (&applier{}).apply, SpeedsPath: path})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	s := onlySpeed(t, again, "embed")
	if read := rateFor(s, speeds.RateUnitInputTokens, speeds.ClockRuntime); read == nil || read.Amount != 500 || read.Ms != 100 {
		t.Fatalf("speed %+v", s)
	}
	if err := os.WriteFile(path, []byte("{damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if list := OpenSpeedBook(path).Snapshot(); len(list) != 0 {
		t.Fatalf("damaged file read as %+v", list)
	}
}

// A finished request records its speed while another writer holds the speed
// file, and the file holds the speed once that writer lets go.
func TestSpeedsRequestNeverWaitsForTheSpeedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "speeds.json")
	p, err := New(Config{Router: router.New(), Decide: (&policy{}).decide, Apply: (&applier{}).apply, SpeedsPath: path})
	if err != nil {
		t.Fatal(err)
	}
	held, release := make(chan struct{}), make(chan struct{})
	holder := make(chan error, 1)
	go func() {
		holder <- cas.Change(path, func(cur []byte) ([]byte, error) {
			close(held)
			<-release
			return []byte("{}"), nil
		})
	}()
	select {
	case <-held:
	case <-t.Context().Done():
		t.Fatal("the file was never held")
	}
	recorded := make(chan struct{})
	go func() {
		p.record(Record{Profile: router.ProfileEmbed, Host: "llama", Model: "nomic", Outcome: wire.ReplyOutcomeCompleted.String(), TokensIn: 500, WallMS: 100})
		close(recorded)
	}()
	select {
	case <-recorded:
	case <-t.Context().Done():
		t.Fatal("the request waited for the speed file")
	}
	onlySpeed(t, p, "embed")
	close(release)
	if err := <-holder; err != nil {
		t.Fatal(err)
	}
	p.Close()
	if list := OpenSpeedBook(path).Snapshot(); len(list) != 1 || list[0].Modality != "embed" {
		t.Fatalf("kept %+v", list)
	}
}

// A kept file whose requests hold values speeds@1 cannot carry starts with
// the requests that fit, and the list still encodes.
func TestSpeedsKeptOutOfRangeValuesAreLeftOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "speeds.json")
	good := `{"Modality":"embed","Model":"nomic","Server":"llama","Place":"local","Rates":[{"unit":"input_tokens","amount":500,"ms":100,"clock":"runtime"}],"End":"2026-12-15T10:00:00Z"}`
	negative := `{"Modality":"embed","Model":"nomic","Server":"llama","Place":"local","Rates":[{"unit":"input_tokens","amount":-5,"ms":100,"clock":"runtime"}],"End":"2026-12-15T09:00:00Z"}`
	long := `{"Modality":"chat","Model":"` + strings.Repeat("m", 300) + `","Server":"llama","Place":"local","Rates":[{"unit":"output_tokens","amount":5,"ms":100,"clock":"runtime"}],"End":"2026-12-15T10:00:00Z"}`
	if err := os.WriteFile(path, []byte(`{"version":1,"setups":[[`+good+`,`+negative+`],[`+long+`]]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	reader := OpenSpeedBook(path).Speeds(t.Context(), true)
	list, err := reader.List("", 64)
	if err != nil || list.Outcome != speeds.SpeedListOutcomeListed || len(list.Speeds) != 1 || list.Speeds[0].Requests != 1 {
		t.Fatalf("list %+v %v", list, err)
	}
	func() {
		defer func() {
			if refused := recover(); refused != nil {
				t.Fatalf("the list does not encode: %v", refused)
			}
		}()
		speeds.EncodeSpeedList(&list)
	}()
}

// While the rights service cannot decide, speeds@1 answers unavailable, and
// a refused caller is still forbidden.
func TestSpeedsAnswerUnavailableWhileRightsCannotDecide(t *testing.T) {
	book := NewSpeedBook()
	down := book.SpeedsFor(t.Context(), "unavailable")
	if list, err := down.List("", 64); err != nil || list.Outcome != speeds.SpeedListOutcomeUnavailable || list.Reason != "rights:unavailable" || list.Refusal != nil {
		t.Fatalf("list %+v %v", list, err)
	}
	if seen, err := down.Observe("", 0); err != nil || seen.Outcome != speeds.SpeedObservationOutcomeUnavailable {
		t.Fatalf("observe %+v %v", seen, err)
	}
	if list, err := book.SpeedsFor(t.Context(), "forbidden").List("", 64); err != nil || list.Outcome != speeds.SpeedListOutcomeForbidden || list.Refusal == nil {
		t.Fatalf("refused list %+v %v", list, err)
	}
}
