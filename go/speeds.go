package inference

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	cas "github.com/openabstractions/abstraction-cas/go"
	router "github.com/openabstractions/abstraction-router/go"
	watch "github.com/openabstractions/abstraction-watch/go"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/abstraction/inference/speeds"
	rightsrefusal "github.com/openabstractions/abstraction-rights/go/abstraction/rights/refusal"
)

const (
	// speedRequests is how many of a setup's newest requests its sums cover.
	speedRequests = 20
	// speedSetups is how many setups the book keeps; the least recently
	// updated goes first.
	speedSetups = 512
	// speedPage is speeds@1's largest page.
	speedPage = 64
)

// SpeedSample is one finished request's timing for the speed book: the
// setup that served it and the work each phase did. A zero amount or
// duration was not observed and leaves its rate out.
type SpeedSample struct {
	Modality      string
	Model         string
	ModelDigest   string
	Server        string
	Machine       string
	Place         wire.ServedPlace
	Engine        string
	EngineVersion string
	Resources     []string
	Settings      string
	Width, Height int32
	Steps, FPS    int32
	// Rates are the phases' amounts and milliseconds.
	Rates []speeds.Rate
	// LoadMS is a model load this request waited for; nil had none.
	LoadMS *int64
	// FirstOutputMS is the time from the engine call to the first output.
	FirstOutputMS *int64
	End           time.Time
}

// SpeedBook keeps a bounded rolling sum per setup of the requests the
// runtime served, and serves them as speeds@1. It holds no request content
// and no caller. Observe wakes on a change; nothing polls.
type SpeedBook struct {
	mu      sync.Mutex
	setups  map[string]*speedSetup
	version int64
	epoch   string
	gate    *watch.Gate
	logged  map[string]bool
	// path is the file the book keeps its setups in; empty keeps none.
	path string
	// writing is true while one keeper goroutine writes the file; kept
	// wakes Flush when it stops. Both are guarded by mu.
	writing bool
	kept    *sync.Cond
}

// speedsFileLimit bounds the kept file: 512 setups of 20 requests.
const speedsFileLimit = 16 << 20

// keptSpeeds is the kept file's form: each setup's newest requests.
type keptSpeeds struct {
	Version int             `json:"version"`
	Setups  [][]SpeedSample `json:"setups"`
}

// OpenSpeedBook makes a book kept in the file at path. A missing file
// starts empty. A damaged file starts empty with a log line, and the next
// request rewrites it.
func OpenSpeedBook(path string) *SpeedBook {
	b := NewSpeedBook()
	b.path = path
	data, err := cas.ReadLimit(path, speedsFileLimit)
	if err != nil || len(data) == 0 {
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Info("inference speeds: starting empty", "path", path, "error", err.Error())
		}
		return b
	}
	var kept keptSpeeds
	if err := json.Unmarshal(data, &kept); err != nil || kept.Version != 1 {
		slog.Info("inference speeds: the kept speeds are damaged; starting empty", "path", path)
		return b
	}
	dropped := 0
	for _, saved := range kept.Setups {
		recent := make([]SpeedSample, 0, min(len(saved), speedRequests))
		for _, sample := range saved {
			if len(recent) == speedRequests {
				break
			}
			if sample.Place == "" {
				sample.Place = wire.ServedPlaceLocal
			}
			if !sample.valid() || len(recent) > 0 && sample.key() != recent[0].key() {
				dropped++
				continue
			}
			recent = append(recent, sample)
		}
		if len(recent) == 0 {
			continue
		}
		setup := &speedSetup{sample: recent[0], recent: recent[:min(len(recent), speedRequests)], updated: recent[0].End}
		for _, r := range setup.recent {
			if r.LoadMS != nil {
				v := *r.LoadMS
				setup.loadMS = &v
				break
			}
		}
		if len(b.setups) < speedSetups {
			b.setups[recent[0].key()] = setup
		}
	}
	if dropped > 0 {
		slog.Info("inference speeds: left out kept requests with values out of range", "path", path, "requests", dropped)
	}
	return b
}

// valid reports whether every value of the sample fits speeds@1, so a
// speed built from it always encodes.
func (s SpeedSample) valid() bool {
	text := func(v string, low, high int) bool {
		return len(v) >= low && len(v) <= high && !strings.ContainsFunc(v, unicode.IsControl) && utf8.ValidString(v)
	}
	if !text(s.Modality, 1, 128) || !text(s.Model, 1, 256) || !text(s.Server, 1, 1<<20) || !text(s.Machine, 0, 1<<20) ||
		!text(s.Engine, 0, 128) || !text(s.EngineVersion, 0, 128) || !text(s.ModelDigest, 0, 135) || !text(s.Settings, 0, 135) ||
		!text(string(s.Place), 0, 128) || len(s.Resources) > 16 || len(s.Rates) > 16 {
		return false
	}
	for _, r := range s.Resources {
		if !text(r, 1, 128) {
			return false
		}
	}
	if s.Width < 0 || s.Width > 16384 || s.Height < 0 || s.Height > 16384 || s.Steps < 0 || s.Steps > 10000 || s.FPS < 0 || s.FPS > 1000 {
		return false
	}
	for _, r := range s.Rates {
		if !text(string(r.Unit), 1, 128) || !text(string(r.Clock), 1, 128) || r.Amount < 0 || r.Ms < 1 || r.Amount > math.MaxInt64/speedRequests || r.Ms > math.MaxInt64/speedRequests {
			return false
		}
	}
	for _, v := range []*int64{s.LoadMS, s.FirstOutputMS} {
		if v != nil && (*v < 0 || *v > math.MaxInt64/speedRequests) {
			return false
		}
	}
	return true
}

// keep writes the book's setups to its file until the file holds the
// newest version. It runs on its own goroutine, one at a time, so a request
// never waits for the file. A failed write writes a log line.
func (b *SpeedBook) keep() {
	for {
		b.mu.Lock()
		version := b.version
		kept := keptSpeeds{Version: 1, Setups: make([][]SpeedSample, 0, len(b.setups))}
		for _, setup := range b.setups {
			kept.Setups = append(kept.Setups, setup.recent)
		}
		data, err := json.Marshal(kept)
		b.mu.Unlock()
		if err == nil {
			err = cas.ReplaceLimit(b.path, speedsFileLimit, data)
		}
		if err != nil {
			slog.Info("inference speeds: not kept", "path", b.path, "error", err.Error())
		}
		b.mu.Lock()
		if b.version == version {
			b.writing = false
			b.kept.Broadcast()
			b.mu.Unlock()
			return
		}
		b.mu.Unlock()
	}
}

// Flush waits until the book's file holds every recorded request.
func (b *SpeedBook) Flush() {
	if b == nil {
		return
	}
	b.mu.Lock()
	for b.writing {
		b.kept.Wait()
	}
	b.mu.Unlock()
}

type speedSetup struct {
	sample  SpeedSample
	recent  []SpeedSample
	loadMS  *int64
	updated time.Time
}

// NewSpeedBook makes an empty book.
func NewSpeedBook() *SpeedBook {
	b := &SpeedBook{setups: map[string]*speedSetup{}, gate: watch.NewGate(watch.DefaultWaiters), logged: map[string]bool{},
		epoch: strconv.FormatInt(time.Now().UnixNano(), 36)}
	b.kept = sync.NewCond(&b.mu)
	return b
}

func (s SpeedSample) key() string {
	parts := []string{s.Modality, s.ModelDigest, s.Server, s.Machine, s.Engine, s.EngineVersion, s.Settings, strings.Join(s.Resources, ","),
		strconv.Itoa(int(s.Width)), strconv.Itoa(int(s.Height)), strconv.Itoa(int(s.Steps)), strconv.Itoa(int(s.FPS))}
	if s.ModelDigest == "" {
		parts[1] = "name:" + s.Model
	}
	return strings.Join(parts, "\x00")
}

// Add records one finished request. It never blocks on a reader.
func (b *SpeedBook) Add(s SpeedSample) {
	if b == nil || s.Model == "" || s.Server == "" || s.Modality == "" {
		return
	}
	if len(s.Rates) == 0 && s.LoadMS == nil && s.FirstOutputMS == nil {
		b.missing(s, "timing")
		return
	}
	if !s.valid() {
		b.missing(s, "values in range")
		return
	}
	if s.Place == "" {
		s.Place = wire.ServedPlaceLocal
	}
	key := s.key()
	b.mu.Lock()
	setup := b.setups[key]
	if setup == nil {
		if len(b.setups) >= speedSetups {
			b.dropOldestLocked()
		}
		setup = &speedSetup{}
		b.setups[key] = setup
	}
	setup.sample = s
	setup.recent = append([]SpeedSample{s}, setup.recent...)
	if len(setup.recent) > speedRequests {
		setup.recent = setup.recent[:speedRequests]
	}
	if s.LoadMS != nil {
		v := *s.LoadMS
		setup.loadMS = &v
	}
	setup.updated = s.End
	b.version++
	start := b.path != "" && !b.writing
	if start {
		b.writing = true
	}
	b.mu.Unlock()
	b.gate.Advance()
	if start {
		go b.keep()
	}
}

// missing writes one log line per server, model, modality and fact.
func (b *SpeedBook) missing(s SpeedSample, fact string) {
	if b == nil {
		return
	}
	key := s.Server + "\x00" + s.Model + "\x00" + s.Modality + "\x00" + fact
	b.mu.Lock()
	seen := b.logged[key]
	b.logged[key] = true
	b.mu.Unlock()
	if !seen {
		slog.Info("inference speed: the server reported no "+fact, "server", s.Server, "model", s.Model, "modality", s.Modality)
	}
}

func (b *SpeedBook) dropOldestLocked() {
	var oldest string
	var at time.Time
	for key, setup := range b.setups {
		if oldest == "" || setup.updated.Before(at) {
			oldest, at = key, setup.updated
		}
	}
	delete(b.setups, oldest)
}

func (b *SpeedBook) versionLocked() string {
	return b.epoch + "." + strconv.FormatInt(b.version, 10)
}

// Snapshot is every speed, newest first.
func (b *SpeedBook) Snapshot() []speeds.Speed {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.snapshotLocked()
}

func (b *SpeedBook) snapshotLocked() []speeds.Speed {
	setups := make([]*speedSetup, 0, len(b.setups))
	for _, setup := range b.setups {
		setups = append(setups, setup)
	}
	sort.SliceStable(setups, func(i, j int) bool { return setups[i].updated.After(setups[j].updated) })
	out := make([]speeds.Speed, 0, len(setups))
	for _, setup := range setups {
		out = append(out, setup.speed())
	}
	return out
}

func (setup *speedSetup) speed() speeds.Speed {
	s := setup.sample
	out := speeds.Speed{Modality: s.Modality, Model: s.Model, ModelDigest: s.ModelDigest, EngineSettings: s.Settings,
		ServedBy: wire.ServedBy{Place: s.Place, Server: s.Server, Machine: s.Machine, Engine: s.Engine, EngineVersion: s.EngineVersion, Resources: append([]string(nil), s.Resources...)},
		Rates:    []speeds.Rate{}, Requests: int64(len(setup.recent)), Updated: setup.updated.UTC().Format("2006-01-02T15:04:05.000000Z")}
	if s.Width > 0 || s.Height > 0 || s.Steps > 0 || s.FPS > 0 {
		out.Shape = &speeds.Shape{Width: s.Width, Height: s.Height, Steps: s.Steps, Fps: s.FPS}
	}
	type rateKey struct {
		unit  speeds.RateUnit
		clock speeds.Clock
	}
	sums := map[rateKey]*speeds.Rate{}
	order := []rateKey{}
	var first, firstN int64
	for _, r := range setup.recent {
		for _, rate := range r.Rates {
			k := rateKey{rate.Unit, rate.Clock}
			sum := sums[k]
			if sum == nil {
				sum = &speeds.Rate{Unit: rate.Unit, Clock: rate.Clock}
				sums[k] = sum
				order = append(order, k)
			}
			sum.Amount += rate.Amount
			sum.Ms += rate.Ms
		}
		if r.FirstOutputMS != nil {
			first += *r.FirstOutputMS
			firstN++
		}
	}
	sort.SliceStable(order, func(i, j int) bool {
		if order[i].unit != order[j].unit {
			return order[i].unit < order[j].unit
		}
		return order[i].clock < order[j].clock
	})
	for _, k := range order {
		out.Rates = append(out.Rates, *sums[k])
	}
	if setup.loadMS != nil {
		v := *setup.loadMS
		out.LoadMs = &v
	}
	if firstN > 0 {
		out.FirstOutputMs = &first
		out.FirstOutputRequests = firstN
	}
	return out
}

// Speeds serves speeds@1 to an admitted caller and answers forbidden to
// every other caller.
func (b *SpeedBook) Speeds(ctx context.Context, admitted bool) speeds.Speeds {
	if admitted {
		return b.SpeedsFor(ctx, "")
	}
	return b.SpeedsFor(ctx, "forbidden")
}

// SpeedsFor serves speeds@1 by the caller's admission word: "" admits it,
// unavailable answers unavailable while the rights service cannot decide,
// and every other word answers forbidden.
func (b *SpeedBook) SpeedsFor(ctx context.Context, refused string) speeds.Speeds {
	return speedReader{book: b, ctx: ctx, refused: refused}
}

type speedReader struct {
	book    *SpeedBook
	ctx     context.Context
	refused string
}

func speedRefusal() *rightsrefusal.RefusalDetail {
	return &rightsrefusal.RefusalDetail{Source: rightsrefusal.RefusalSourceRights, Decision: rightsrefusal.RefusalDecisionNotGranted, Ask: rightsrefusal.RefusalAskNone}
}

func (r speedReader) List(cursor string, limit int64) (speeds.SpeedList, error) {
	switch r.refused {
	case "":
	case "unavailable":
		return speeds.SpeedList{Outcome: speeds.SpeedListOutcomeUnavailable, Speeds: []speeds.Speed{}, Reason: "rights:unavailable"}, nil
	default:
		return speeds.SpeedList{Outcome: speeds.SpeedListOutcomeForbidden, Speeds: []speeds.Speed{}, Refusal: speedRefusal()}, nil
	}
	if limit < 1 || limit > speedPage {
		return speeds.SpeedList{Outcome: speeds.SpeedListOutcomeInvalid, Speeds: []speeds.Speed{}, Reason: "request:limit"}, nil
	}
	b := r.book
	b.mu.Lock()
	version := b.versionLocked()
	all := b.snapshotLocked()
	b.mu.Unlock()
	start := 0
	if cursor != "" {
		at, offset, ok := strings.Cut(cursor, "@")
		n, err := strconv.Atoi(offset)
		if !ok || at != version || err != nil || n < 0 || n > len(all) {
			return speeds.SpeedList{Outcome: speeds.SpeedListOutcomeGap, Speeds: []speeds.Speed{}, Version: version}, nil
		}
		start = n
	}
	end := min(start+int(limit), len(all))
	out := speeds.SpeedList{Outcome: speeds.SpeedListOutcomeListed, Speeds: all[start:end], Version: version}
	if end < len(all) {
		out.Next = version + "@" + strconv.Itoa(end)
	}
	return out, nil
}

func (r speedReader) Observe(version string, waitMs int64) (speeds.SpeedObservation, error) {
	switch r.refused {
	case "":
	case "unavailable":
		return speeds.SpeedObservation{Outcome: speeds.SpeedObservationOutcomeUnavailable, Reason: "rights:unavailable"}, nil
	default:
		return speeds.SpeedObservation{Outcome: speeds.SpeedObservationOutcomeForbidden, Refusal: speedRefusal()}, nil
	}
	b := r.book
	current := ""
	outcome, err := b.gate.Wait(r.ctx, time.Duration(waitMs)*time.Millisecond, watch.Probe{Read: func() (bool, error) {
		b.mu.Lock()
		defer b.mu.Unlock()
		current = b.versionLocked()
		return current != version, nil
	}})
	if err != nil || outcome == watch.Busy || outcome == watch.Failed {
		return speeds.SpeedObservation{Outcome: speeds.SpeedObservationOutcomeUnavailable, Reason: "speeds:unavailable"}, nil
	}
	if outcome == watch.Unchanged || current == version {
		return speeds.SpeedObservation{Outcome: speeds.SpeedObservationOutcomeUnchanged, Version: version}, nil
	}
	return speeds.SpeedObservation{Outcome: speeds.SpeedObservationOutcomeChanged, Version: current}, nil
}

// hostEngine names the engine package a host runs and its build, when the
// host's registration reports exactly one engine.
func hostEngine(host *router.Host) (string, string) {
	if host == nil || len(host.Engines) != 1 {
		return "", ""
	}
	return host.Engines[0].ID, host.Engines[0].Version
}

// hostModelDigest is the content digest of the model a host serves under
// name, when its registration names exactly one main object for it.
func hostModelDigest(host *router.Host, name string) string {
	if host == nil {
		return ""
	}
	found := ""
	for _, object := range host.EngineObjects {
		if object.Digest == "" || object.Role != "" && object.Role != "main" {
			continue
		}
		for _, engine := range object.Engines {
			if engine.Model == name && found != object.Digest {
				if found != "" {
					return ""
				}
				found = object.Digest
			}
		}
	}
	return found
}

// setupOf fills the record's engine and model digest from the host that
// served it.
func (r *Record) setupOf(host *router.Host) {
	r.Engine, r.EngineVersion = hostEngine(host)
	r.ModelDigest = hostModelDigest(host, r.Model)
}

// rate is one phase's work. A phase the runtime's clock timed under one
// millisecond counts as one millisecond.
func rate(unit speeds.RateUnit, amount, ms int64, clock speeds.Clock) (speeds.Rate, bool) {
	if ms == 0 && clock == speeds.ClockRuntime {
		ms = 1
	}
	if amount <= 0 || ms <= 0 {
		return speeds.Rate{}, false
	}
	return speeds.Rate{Unit: unit, Amount: amount, Ms: ms, Clock: clock}, true
}

// parseSize reads an image or video size written as WIDTHxHEIGHT.
func parseSize(size string) (int32, int32) {
	w, h, ok := strings.Cut(strings.ToLower(size), "x")
	if !ok {
		return 0, 0
	}
	width, err1 := strconv.Atoi(w)
	height, err2 := strconv.Atoi(h)
	if err1 != nil || err2 != nil || width < 1 || height < 1 || width > 16384 || height > 16384 {
		return 0, 0
	}
	return int32(width), int32(height)
}

// speedSample derives the speed sample of one finished record. Records of
// refused, failed or relayed requests give none.
func speedSample(r Record, end time.Time) (SpeedSample, bool) {
	if r.Outcome != wire.ReplyOutcomeCompleted.String() || r.Model == "" || r.Host == "" || r.Domain != "" || r.DelegatedTiming != nil {
		return SpeedSample{}, false
	}
	s := SpeedSample{Model: r.Model, ModelDigest: r.ModelDigest, Server: r.Host, Place: r.Placement, Engine: r.Engine, EngineVersion: r.EngineVersion,
		Resources: r.Resources, Width: r.Width, Height: r.Height, Steps: r.Steps, FPS: r.FPS, End: end}
	if s.Place == "" {
		s.Place = wire.ServedPlaceLocal
	}
	add := func(unit speeds.RateUnit, amount, ms int64, clock speeds.Clock) {
		if v, ok := rate(unit, amount, ms, clock); ok {
			s.Rates = append(s.Rates, v)
		}
	}
	t := r.Timing
	if t != nil && (t.Load == "cold" || t.Load == "warm") && t.LoadMS != nil {
		v := *t.LoadMS
		s.LoadMS = &v
	}
	callMS := r.WallMS
	if t != nil {
		if t.QueueMS != nil {
			callMS -= *t.QueueMS
		}
		if s.LoadMS != nil {
			callMS -= *s.LoadMS
		}
	}
	switch r.Profile {
	case "", router.ProfileChat:
		s.Modality = router.ProfileChat
		if t == nil {
			break
		}
		if t.PrefillMS != nil {
			v := *t.PrefillMS
			s.FirstOutputMS = &v
			if t.PrefillTokens != nil {
				add(speeds.RateUnitInputTokens, *t.PrefillTokens, *t.PrefillMS, speeds.ClockRuntime)
			}
		}
		if t.Engine.PromptMS != nil && t.PrefillTokens != nil {
			add(speeds.RateUnitInputTokens, *t.PrefillTokens, int64(*t.Engine.PromptMS+0.5), speeds.ClockEngine)
		}
		if t.DecodeMS != nil {
			add(speeds.RateUnitOutputTokens, r.TokensOut, *t.DecodeMS, speeds.ClockRuntime)
		}
	case router.ProfileEmbed:
		s.Modality = router.ProfileEmbed
		add(speeds.RateUnitInputTokens, r.TokensIn, callMS, speeds.ClockRuntime)
	case router.ProfileImage:
		s.Modality = router.ProfileImage
		add(speeds.RateUnitImages, r.Images, callMS, speeds.ClockRuntime)
		if r.Steps > 0 {
			add(speeds.RateUnitSteps, int64(r.Steps)*r.Images, callMS, speeds.ClockRuntime)
		}
	case router.ProfileVideo:
		s.Modality = router.ProfileVideo
		add(speeds.RateUnitVideoMs, r.MediaMS, callMS, speeds.ClockRuntime)
	case router.ProfileSpeech:
		s.Modality = router.ProfileSpeech
		add(speeds.RateUnitAudioMs, r.MediaMS, callMS, speeds.ClockRuntime)
		s.FirstOutputMS = r.FirstOutputMS
	case router.ProfileTranscription:
		s.Modality = router.ProfileTranscription
		add(speeds.RateUnitAudioMs, r.MediaMS, callMS, speeds.ClockRuntime)
	default:
		return SpeedSample{}, false
	}
	return s, true
}

// noteSpeed adds a finished record to the provider's speed book.
func (p *Provider) noteSpeed(r Record) {
	s, ok := speedSample(r, p.cfg.Now())
	if !ok {
		return
	}
	if len(s.Rates) == 0 {
		p.speeds.missing(s, "work amounts")
	}
	p.speeds.Add(s)
}

// Speeds is the book of how fast each model ran on the requests this
// provider served.
func (p *Provider) Speeds() *SpeedBook { return p.speeds }

// speechAudio measures the audio a speech request produced from the bytes
// it streamed: raw PCM at 24000 Hz mono 16-bit, or WAV by its header. Other
// formats leave the length unknown.
type speechAudio struct {
	format wire.SpeechFormat
	head   []byte
	bytes  int64
	first  time.Time
}

func (a *speechAudio) add(chunk []byte, now time.Time) {
	if len(chunk) == 0 {
		return
	}
	if a.first.IsZero() {
		a.first = now
	}
	if len(a.head) < 44 {
		a.head = append(a.head, chunk[:min(len(chunk), 44-len(a.head))]...)
	}
	a.bytes += int64(len(chunk))
}

func (a *speechAudio) ms() int64 {
	switch a.format {
	case wire.SpeechFormatPcm:
		return a.bytes * 1000 / 48000
	case wire.SpeechFormatWav:
		if len(a.head) < 44 || string(a.head[0:4]) != "RIFF" || string(a.head[8:12]) != "WAVE" {
			return 0
		}
		byteRate := int64(a.head[28]) | int64(a.head[29])<<8 | int64(a.head[30])<<16 | int64(a.head[31])<<24
		if byteRate <= 0 || a.bytes <= 44 {
			return 0
		}
		return (a.bytes - 44) * 1000 / byteRate
	}
	return 0
}

type modelLoadKey struct{}

// ReportModelLoad is called by an engine that loaded the request's model
// before it generated, with the load's milliseconds on its own clock. The
// speed of the request leaves the load out of its generation time and shows
// it as the setup's last load.
func ReportModelLoad(ctx context.Context, ms int64) {
	if report, ok := ctx.Value(modelLoadKey{}).(func(int64)); ok && ms >= 0 {
		report(ms)
	}
}

func withModelLoadReport(ctx context.Context, report func(int64)) context.Context {
	var once sync.Once
	return context.WithValue(ctx, modelLoadKey{}, func(ms int64) { once.Do(func() { report(ms) }) })
}
