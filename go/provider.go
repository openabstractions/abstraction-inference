// Package inference is the runtime provider of abstraction.inference/chat@1.
// It picks a host through the router, decides abstraction.inference/complete
// for the bound caller, holds per-credential ceilings, applies a hosted host's
// credential through the credentials applier for each outgoing request, and
// streams the upstream reply as retained deltas observed in bounded pages.
package inference

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/openabstractions/abstraction-facade/go-core/bydigest"
	rightsclient "github.com/openabstractions/abstraction-rights/go/client"
	"github.com/openabstractions/abstraction-rights/go/service/enforce"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
	watch "github.com/openabstractions/abstraction-watch/go"
)

// Contract names and vocabulary this provider serves.
const (
	Contract           = "abstraction.inference/chat@1"
	ActionComplete     = "abstraction.inference/complete"
	ActionHostManage   = "abstraction.inference/host.manage"
	ActionKeyIssue     = "abstraction.inference/key.issue"
	ActionAuditRead    = "abstraction.inference/audit.read"
	GuaranteeLocalOnly = "abstraction.inference/local-only@1"
	GuaranteeHosted    = "abstraction.inference/hosted-allowed@1"
	FeatureTools       = "abstraction.inference/tools@1"
	FeatureJSONSchema  = "abstraction.inference/json-schema@1"
	FeatureVision      = "abstraction.inference/vision@1"
	// SleepInterruptedReason ends a call that the computer's sleep
	// interrupted. The outcome is unavailable; the caller may repeat it.
	SleepInterruptedReason = "sleep:interrupted"
)

// ResourceHost is the rights resource of complete for one host.
func ResourceHost(name string) string { return "host:" + name }

// requestGuaranteeWords projects typed request choices into the router's open
// guarantee vocabulary. Validation runs before this boundary.
func requestGuaranteeWords(values []wire.RequestGuarantee) []string {
	words := make([]string, len(values))
	for i, value := range values {
		words[i] = string(value)
	}
	return words
}

// Subject is the bound caller: account identifier and normalized absolute
// executable path, asserted by the receiving boundary from Program proof.
type Subject struct{ Account, Program string }

// Decider answers a rights decision with its outcome word (permitted, denied,
// not_granted, unknown_action). An error means the decision point could not
// answer, and reads unavailable. ctx carries the peer the receiving boundary
// bound subject from (PeerFromContext), or nil on a route that verified none.
type Decider func(ctx context.Context, subject Subject, action, resource string) (string, error)

type peerKey struct{}

// WithPeer attaches the peer a boundary bound the call's subject from: the
// identity evidence its listener verified, code signature included. A route
// that verified no peer for the subject passes nil, which also drops a peer
// ctx already carried. The call's decisions read each program file's
// identity once (identity.WithCallPrograms).
func WithPeer(ctx context.Context, peer *identity.Peer) context.Context {
	return context.WithValue(identity.WithCallPrograms(ctx), peerKey{}, peer)
}

// PeerFromContext is the peer WithPeer attached to ctx, or nil.
func PeerFromContext(ctx context.Context) *identity.Peer {
	peer, _ := ctx.Value(peerKey{}).(*identity.Peer)
	return peer
}

// BrowserExtension is the browser extension a gateway window call came from,
// which the window admitted by the exact origin the person added
// (GATEWAY-OLLAMA-SURFACE, ruling 39). The call's subject stays the browser
// program the connection was bound to. Name is what the browser's
// installed-extension record calls the extension, empty when it could not be
// read; it is display text the extension itself wrote and proves nothing.
// Browser is the browser program's display name.
type BrowserExtension struct{ Origin, Name, Browser string }

type extensionKey struct{}

// WithExtension attaches the extension a call came from; a first-use
// question the call admits names it beside its browser.
func WithExtension(ctx context.Context, e BrowserExtension) context.Context {
	return context.WithValue(ctx, extensionKey{}, e)
}

// ExtensionFromContext is the extension WithExtension attached to ctx.
func ExtensionFromContext(ctx context.Context) (BrowserExtension, bool) {
	e, ok := ctx.Value(extensionKey{}).(BrowserExtension)
	return e, ok && e.Origin != ""
}

// Applier applies credential name for one outgoing request of subject to
// target, a lowercase host name, as consumer. It returns the headers and
// "applied", or nil and the applier's outcome word ("unavailable" when the
// holder or its decision point cannot answer).
type Applier func(ctx context.Context, subject Subject, consumer, name, target string) (map[string]string, string)

// Admitter is a check a provider registers for work its own program does on
// the picked host before a call is decided: a load, a warm-up, anything that
// keeps its own refusal word instead of turning into an upstream failure. A
// false answer carries the provider's own reason word and refuses the
// operation after authority and credential preflight (INF-A5). ctx carries
// the request's profile, read by AdmissionProfile.
type Admitter func(ctx context.Context, host *router.Host, model string) (reason string, ok bool)

// ContentOutcome is the result of resolving one digest for the original
// caller. The resolver enforces the caller's content scope before returning
// bytes.
type ContentOutcome string

const (
	ContentResolved    ContentOutcome = "resolved"
	ContentUnknown     ContentOutcome = "unknown"
	ContentForbidden   ContentOutcome = "forbidden"
	ContentUnavailable ContentOutcome = "unavailable"
	ContentTooLarge    ContentOutcome = "too_large"
	// ContentIsText: the digest names the caller's stored chat text, which
	// is never a picture or audio.
	ContentIsText ContentOutcome = "text"
)

// ContentResolver reads at most maxBytes of digest for subject. Resolved bytes
// must be the complete content named by the canonical SHA-256 digest.
type ContentResolver func(ctx context.Context, subject Subject, digest string, maxBytes int64) ([]byte, ContentOutcome)

// contentOpener opens digest for subject as a stream. The caller verifies
// the bytes against digest.
type contentOpener func(ctx context.Context, subject Subject, digest string) (io.ReadCloser, ContentOutcome)

// ContentCommitter publishes generated bytes under digest after rechecking the
// same authorization PrepareContentWrite preflighted. It is single-use.
type ContentCommitter func(ctx context.Context, digest string, data []byte) ContentOutcome

// ContentWritePreparer authorizes a generated output before upstream spend.
// profile is the stable output resource suffix (for speech, output:speech).
type ContentWritePreparer func(ctx context.Context, subject Subject, profile, mediaType string, maxBytes int64) (ContentCommitter, ContentOutcome)

// Routes a caller reaches chat@1 by, recorded in Record.Route.
const (
	RouteNative = "native"
	RouteWindow = "window"
	RouteRemote = "remote"
)

// ClaimExtension is the request extension a delegating runtime sets to the
// program that asked it. A remote runtime records it as a claim attributed to
// the mapped caller and decides nothing on it. A leaf provider records it from
// a designated runtime. The provider removes it with every other reserved key
// before an adapter or engine sees the request (separateExtensions).
const ClaimExtension = "openabstractions/claimed-program"

type routeKey struct{}

type executionPlacementKey struct{}
type leafExecutionKey struct{}
type executionBindingKey struct{}

// ExecutionPlacement is the fixed execution policy of the endpoint that
// admitted a call. It is attached by the service boundary, independent of
// request fields.
type ExecutionPlacement uint8

const (
	ExecutionAny ExecutionPlacement = iota
	ExecutionLocal
	ExecutionRemote
)

// WithExecutionPlacement attaches the immutable policy of the receiving
// endpoint to an admitting call.
func WithExecutionPlacement(ctx context.Context, placement ExecutionPlacement) context.Context {
	return context.WithValue(ctx, executionPlacementKey{}, placement)
}

func executionPlacementOf(ctx context.Context) ExecutionPlacement {
	if placement, ok := ctx.Value(executionPlacementKey{}).(ExecutionPlacement); ok {
		return placement
	}
	return ExecutionAny
}

// WithLeafExecution marks an endpoint as an initial one-hop provider. Its
// requests may execute on leaf backends and cannot delegate to another OA
// native or remote runtime.
func WithLeafExecution(ctx context.Context) context.Context {
	return context.WithValue(ctx, leafExecutionKey{}, true)
}

// ExecutionBinding pins admission to the logical host and declaration
// generation selected by a mediated service endpoint.
type ExecutionBinding struct {
	Host      string
	BindingID string
}

// WithExecutionBinding attaches the route selected by resolution. An empty
// binding leaves ordinary router selection in effect.
func WithExecutionBinding(ctx context.Context, binding ExecutionBinding) context.Context {
	return context.WithValue(ctx, executionBindingKey{}, binding)
}

type route struct{ name, rung, domain, claim string }

// WithRoute marks ctx with the route a caller took and the rung of proof its
// boundary bound it at (identity Peer.Rung). Start records both.
func WithRoute(ctx context.Context, name, rung string) context.Context {
	return context.WithValue(ctx, routeKey{}, route{name: name, rung: rung})
}

// WithRemote marks ctx as a call over the remote transport from the caller
// its certificate maps to, domain. Start records the route, the rung and the
// domain, and the request's claim extension as a claim.
func WithRemote(ctx context.Context, domain, rung string) context.Context {
	return context.WithValue(ctx, routeKey{}, route{name: RouteRemote, rung: rung, domain: domain})
}

func routeOf(ctx context.Context) route {
	if r, ok := ctx.Value(routeKey{}).(route); ok {
		return r
	}
	return route{name: RouteNative}
}

func servedPlace(host *router.Host) wire.ServedPlace {
	if host == nil {
		return ""
	}
	if host.Domain != "" {
		return wire.ServedPlaceRemote
	}
	if host.Hosted {
		return wire.ServedPlaceHosted
	}
	return wire.ServedPlaceLocal
}

// Record is one log record: an ended operation or an admission refusal. It
// carries names and counts, never header values or message content.
type Record struct {
	// Placement records the selected host's execution placement; empty is absent.
	Placement wire.ServedPlace
	Operation string
	// ChatVersion identifies the receiving chat contract; zero preserves legacy logs.
	ChatVersion int
	// ChatUsage keeps chat observation presence, including reported zero.
	ChatUsage    *wire.ChatUsage
	FinishReason string
	Timing       *RequestTiming
	// DelegatedTiming is the serving runtime's claim, never a local phase fact.
	DelegatedTiming *DelegatedTiming
	// Profile is the host profile of the call: embed for embed@1, "" for chat.
	Profile      string
	Route        string
	Rung         string
	Account      string
	Program      string
	Host         string
	Model        string
	Family       string
	Credential   string
	Outcome      string
	Reason       string
	Ceiling      string
	TokensIn     int64
	TokensOut    int64
	AudioSeconds int64
	Characters   int64
	Images       int64
	WallMS       int64
	// Domain is the remote host a delegated operation went to, or on the
	// remote runtime the caller its certificate maps to.
	Domain string
	// Claim is the program a delegating runtime says asked: attributed to
	// Domain on a remote runtime, and to Program, the designated runtime, on a
	// leaf provider. A claim from any other caller is never recorded.
	Claim string
	// Preferred, PreferredHost and Selection record a named selection
	// policy's choice (INF-R1). Preferred is the policy's first model.
	// PreferredHost is the host that served it, or after a fallback the hosts
	// known unavailable for it, comma-separated. Selection is the selection
	// reason word. Host and Model always name the route that ran. For an explicit
	// model request Preferred is the asked model and Selection is explicit_model.
	Preferred     string
	PreferredHost string
	Selection     string
	// ChatInputSize is the optional numbers-only input measurement for an
	// attested native chat@3 operation. Its estimates are separate from usage.
	ChatInputSize *chatInputSize `json:"-"`
	// Engine and EngineVersion name the engine package that served the
	// request and its build, when its host reports one engine.
	Engine, EngineVersion string `json:"-"`
	// ModelDigest is the served model's content digest, when its host
	// names one.
	ModelDigest string `json:"-"`
	// Resources are the resource-table names the engine's lease held.
	Resources []string `json:"-"`
	// Width, Height, Steps and FPS are the output shape a picture or video
	// request asked for; zero is unknown.
	Width, Height, Steps, FPS int32 `json:"-"`
	// MediaMS is the audio or video length a request produced or read.
	MediaMS int64 `json:"-"`
	// FirstOutputMS is the time from the engine call to its first output.
	FirstOutputMS *int64 `json:"-"`
}

// selectionNote is a named policy's choice, carried from selection into the
// records of the request it admitted or refused.
type selectionNote struct {
	preferred, preferredHost string
	// reason is zero when nothing was selected.
	reason wire.SelectionReason
}

func (n selectionNote) apply(r *Record) {
	r.Preferred, r.PreferredHost, r.Selection = n.preferred, n.preferredHost, n.reason.String()
}

// Config composes a provider. Router, Decide and Apply are required.
type Config struct {
	// ChatLogicalOwner is the restart-stable identity supplied by trusted
	// composition: the runtime's Job owner, or a designated leaf's declared
	// provider name. Blank leaves chat@3 unavailable until bound.
	ChatLogicalOwner string
	Router           *router.Router
	// PairedReach says whether a request with neither local-only@1 nor
	// hosted-allowed@1 may run on one of the person's paired runtimes
	//. Read with ask false it answers without asking: a pairing
	// that predates the sending side's consent reads PairedUnasked. Read
	// with ask true it asks the person once for such a pairing and records
	// the answer. Nil admits no paired runtime without hosted-allowed@1.
	PairedReach func(ctx context.Context, host *router.Host, ask bool) PairedConsent
	Decide      Decider
	Apply       Applier
	// Standing decides again, asking nobody, whether the subject of a
	// running operation or durable job may still complete on its server and
	// use its credential (INF-A6). Nil decides complete through Decide and no
	// credential, which suits a leaf provider whose Decide is static; a
	// runtime whose Decide admits first-use questions sets it.
	Standing StandingDecider
	// CancelledWith is told that the job executor sent the headers a plan
	// applied for credential once more, only to cancel upstream work after
	// the subject's use of that credential was refused (INF-A6); a refusal
	// of complete alone tells it nothing. The runtime records it in the
	// credential audit (credentials CRED-A7). Nil disables this exception.
	CancelledWith func(ctx context.Context, subject Subject, consumer, credential, target string)
	// ImageEngine serves explicitly composed local image hosts. The inference
	// provider retains request admission, bounds and caller-owned publication.
	ImageEngine ImageEngine
	// ImageEngineHost is the exact router declaration served by ImageEngine.
	// A local callback must never execute a different selected engine host.
	ImageEngineHost *router.Host
	// Waiting names why a model no host here serves for a profile is on its
	// way, such as approval:pending for a declaration waiting for the
	// person's Keep; "" when nothing names it. A refusal then carries this
	// word in place of the router's not-here or no-host verdict.
	Waiting func(ctx context.Context, model, profile string) string
	// AwaitIntegration is asked when no host serves a profile. With no
	// installed integration that waits for its update and brings this
	// profile, it answers false and "". Otherwise it waits for the next
	// provider change within ctx and answers true, and at ctx's end it
	// answers integration_update:<app>. renewed is the router's renewal
	// channel taken before the selection read its hosts; its close also
	// ends the wait. When IntegrationWaitAllowed(ctx) is false it answers
	// the reason at once.
	AwaitIntegration func(ctx context.Context, profile string, renewed <-chan struct{}) (retry bool, reason string)
	// AwaitHostPublication checks a negative route against the registry.
	// True means a new publication requires a new host selection.
	AwaitHostPublication func(context.Context) (bool, error)
	// ImageFields maps the vendor extensions ImageFieldsHost declares for
	// the image profile (router.Host.SupportedExtensions) to fields of the
	// OpenAI-compatible image request sent to that host: a string or int64
	// value per field name. It receives only declared keys present in the
	// request and returns the fields, or the extension key whose value it
	// refuses. A field inference sets itself is refused. Nil forwards no
	// extension, and a declared extension the request requires is refused.
	ImageFields func(extensions map[string]string) (map[string]any, string)
	// ImageFieldsHost is the exact OpenAI-compatible host ImageFields serves.
	ImageFieldsHost *router.Host
	// TranscriptionEngine and SpeechEngine serve the exact router
	// declarations TranscriptionEngineHost and SpeechEngineHost in place of
	// the HTTP adapters, as ImageEngine does for image work. The provider
	// keeps admission, bounds and caller-owned publication.
	TranscriptionEngine     TranscriptionEngine
	TranscriptionEngineHost *router.Host
	SpeechEngine            SpeechEngine
	SpeechEngineHost        *router.Host
	// ResolveSelectionV2 reads the same scoped store with optional logical
	// provider pins. When configured it serves both chat@2 and image@2.
	ResolveSelectionV2 SelectionResolverV2
	// DeclaredChooser reports whether the caller's kept declaration names a
	// chooser called name of modality, a router profile. transcription@1
	// and speech@1 StartByPolicy resolve only a declared chooser's policy.
	// Nil refuses StartByPolicy as unavailable.
	DeclaredChooser func(ctx context.Context, subject Subject, name, modality string) (bool, error)
	// EvaluatePrefix, when set, serves preload@1 for the OpenAI-compatible
	// servers this provider sends to itself: it has the server evaluate a
	// chat request's prefix (INF-PL2). Nil answers unsupported_feature for
	// every such server.
	EvaluatePrefix PrefixEvaluator
	// Admit runs after request, authority, content, budget and credential
	// preflight, before accepted execution. Nil runs nothing. A false answer
	// refuses the operation `unavailable` with the
	// hook's reason, or `not_permitted` when the reason is exactly that word
	// (INF-A5).
	Admit Admitter
	// FreeCapacity declares that Admit enforces chat@3's free-capacity
	// restriction. Admit remains the sole admission hook. False, or nil Admit,
	// refuses the guarantee on a direct host.
	FreeCapacity bool
	// WaitExecution prepares an accepted chat operation using its own lifetime.
	// Admission authority remains in Admit. Nil starts the adapter immediately.
	WaitExecution func(context.Context, *router.Host, string) ExecutionPreparation
	// SpeedsPath is the file the provider keeps its measured speeds in, so
	// they outlast a restart. Empty keeps them in memory only.
	SpeedsPath string
	// ResolveContent reads image digests after host authorization and before
	// credentials or an upstream request. It is required by requests that use
	// vision@1 and receives the original bound caller.
	ResolveContent ContentResolver
	// OpenContent opens a picture a chat@3 request names, with the same
	// authorization as ResolveContent and no size bound, for a body that
	// writes it as it reads. Nil reads every picture whole.
	OpenContent contentOpener
	// StoredText opens the stored message lists and part texts a chat@3
	// request names. Nil reads a request naming any as
	// content:unavailable.
	StoredText StoredTextReader
	// HoldStoredText holds subject's stored objects of digests in one step
	// and answers each one's size, or -1 for one subject has not stored.
	// The store keeps a held object until release runs. Nil opens each list
	// to learn that it is there.
	HoldStoredText func(subject Subject, digests []string) (sizes []int64, release func())
	// AskInput is told that a request of subject consumes input of an input
	// profile (InputImage or InputAudio) and was refused for want of a grant:
	// its complete decision read not_granted, or its input read was refused
	// (INF-V4). The runtime may admit the paired first-use question for that
	// profile. Nil asks nothing.
	AskInput func(ctx context.Context, subject Subject, profile string)
	// AskOutput is told that a durable job or an image@1 or speech@1 call of
	// subject was refused because it may not write and read back its output
	// under an output profile (image, video or speech): content.write or
	// content.read on output:<profile> was not granted. The runtime may admit the paired first-use question for that
	// profile, whose answer covers only outputs the program's own work
	// produced (INF-V4, INF-S7). Nil asks nothing; a host whose
	// PrepareContentWrite admits the question itself, for calls and jobs
	// alike, leaves it nil.
	AskOutput func(ctx context.Context, subject Subject, profile string)
	// PrepareContentWrite authorizes and returns a single-use generated-output
	// commit capability. Speech requires it before upstream spend.
	PrepareContentWrite ContentWritePreparer
	// MaxSpeechBytes bounds one generated speech result; default 64 MiB.
	MaxSpeechBytes int64
	// MaxGeneratedImageBytes bounds each generated image; default 20 MiB.
	MaxGeneratedImageBytes int64
	// MaxImageOutputBytes bounds all generated images in one operation; default 64 MiB.
	MaxImageOutputBytes int64
	// MaxVideoOutputBytes bounds one generated video clip, which the job
	// executor writes to the content store; default 512 MiB, the clip is
	// held in memory until it is stored.
	MaxVideoOutputBytes int64
	// Ceilings holds per-credential limits and counts; nil means none.
	Ceilings *Ceilings
	// Record receives one record per ended operation and per admission refusal.
	Record func(Record)
	// OnError receives provider faults. Messages carry no header value.
	OnError func(error)
	// HTTP sends hosted requests when SingleSend is false. Nil uses a
	// client without a total timeout and with http.DefaultTransport. A
	// host using this path must meet INF-C1. The cancel exception in CRED-A7
	// requires the provider's SingleSend client.
	HTTP *http.Client
	// LocalHTTP returns the verified client for an admitted local HTTP host.
	// The transport proves the engine program at connect. Local requests
	// follow no redirects and use the request context's deadline. Nil refuses
	// local HTTP hosts.
	LocalHTTP func(ctx context.Context, host *router.Host) (*http.Client, error)
	// LiveDialer opens local vendor realtime sessions after the service applies
	// rights, budget, credential and redirect policy. Nil leaves local realtime
	// unavailable; remote live sessions use the shared transport independently.
	LiveDialer LiveDialer
	// Retention keeps an ended operation observable; default one minute.
	Retention time.Duration
	// Idle cancels an operation nobody observes; default ten seconds.
	Idle time.Duration
	// ResumeIdle is Idle, and the least retention, for an operation whose
	// caller's last Observe returned its page before the end: a caller such
	// as an agent tool that answers "working" with a handle and resumes after
	// its own turn. Default five minutes; never shorter than Idle.
	ResumeIdle time.Duration
	// JobIdle is Idle for an image operation a durable job owns
	// (JobExtension), which also stays observable for at least JobIdle after
	// it ends; default ten minutes (INF-G5).
	JobIdle time.Duration
	// RetainedDeltas bounds the readable deltas per operation; default 4096.
	RetainedDeltas int
	// MaxOperations bounds a subject's unended operations; default 8.
	MaxOperations int
	// SurveyAge opts into explicit full reads. Zero leaves timing to Router's per-host bounds.
	SurveyAge time.Duration
	// Now is the clock; nil uses time.Now.
	Now func() time.Time
	// Wake holds the machine awake for a running operation in subject's name.
	// The returned function ends the hold; it is nil when nothing is held. A
	// nil Wake holds nothing awake; an error is reported and never fails the call.
	Wake func(ctx context.Context, subject Subject, why string) (func(), error)
	// Resume, when non-nil, delivers one value each time the computer resumes
	// from sleep. Hosted operations running then end unavailable with
	// SleepInterruptedReason; an operation on this machine goes on.
	Resume <-chan struct{}
	// SingleSend makes hosted requests use the provider's own HTTP/1.1
	// client, with a new connection for each request. HTTP must be nil.
	// This client is independent of changes to http.DefaultTransport.
	SingleSend bool
}

// Provider serves chat@1 for bound subjects.
type Provider struct {
	requests *listen.RequestTable
	// checkedLists remembers stored lists already checked, by digest.
	checkedLists *checkedLists
	// listLengths remembers stored lists' encoded lengths in a body.
	listLengths      *listLengths
	chat3History     *chat3History
	cfg              Config
	hostedHTTP       *http.Client
	hostedSingleSend bool
	mu               sync.Mutex
	ops              map[string]*operation
	pendingStarts    map[*operation]struct{}
	observe          *watch.Gate
	pendingModels    map[string]int
	pendingSubjects  map[Subject]int
	surveyed         time.Time
	survey           sync.Mutex
	ctx              context.Context
	stop             context.CancelFunc
	done             chan struct{}
	runs             sync.WaitGroup
	// watchKick wakes the watch when an operation is admitted (wakeWatch).
	watchKick chan struct{}
	// forgotten advances each time the watch forgets an operation
	// (AwaitBindingOperations).
	forgotten *watch.Gate
	// speeds is how fast each setup ran on the requests this provider served.
	speeds *SpeedBook
}

// admittedHTTP fixes the transport before features, rights, and effect checks.
// A native, delegated, or provider-callback route makes no HTTP adapter call.
func (p *Provider) admittedHTTP(ctx context.Context, host *router.Host, callback bool) (*http.Client, string) {
	if callback || host.Wire == router.WireNative || host.Wire == router.WireRemote {
		return nil, ""
	}
	if host.Hosted {
		client := *p.hostedHTTP
		return &client, ""
	}
	reason := "engine:unverified:" + host.Name
	if p.cfg.LocalHTTP == nil {
		return nil, reason
	}
	client, err := p.cfg.LocalHTTP(ctx, host)
	if err != nil || client == nil || client.Transport == nil {
		return nil, reason
	}
	verified := *client
	verified.Timeout = 0
	verified.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &verified, ""
}

// New starts a provider and its idle and retention watchdog. Close stops it.
func New(cfg Config) (*Provider, error) {
	if cfg.SingleSend && cfg.HTTP != nil {
		return nil, errors.New("inference: HTTP must be nil when SingleSend is enabled")
	}
	if cfg.Router == nil || cfg.Decide == nil || cfg.Apply == nil {
		return nil, errors.New("inference: router, decision function and applier required")
	}
	hostedHTTP := cfg.HTTP
	switch {
	case cfg.SingleSend:
		hostedHTTP = singleSendClient()
	case hostedHTTP == nil:
		hostedHTTP = &http.Client{}
	}
	if err := validateEngineHosts(&cfg); err != nil {
		return nil, err
	}
	if cfg.MaxSpeechBytes <= 0 {
		cfg.MaxSpeechBytes = 64 << 20
	}
	if cfg.MaxGeneratedImageBytes <= 0 {
		cfg.MaxGeneratedImageBytes = 20 << 20
	}
	if cfg.MaxImageOutputBytes <= 0 {
		cfg.MaxImageOutputBytes = 64 << 20
	}
	if cfg.MaxVideoOutputBytes <= 0 {
		cfg.MaxVideoOutputBytes = 512 << 20
	}
	if cfg.Retention <= 0 {
		cfg.Retention = time.Minute
	}
	if cfg.Idle <= 0 {
		cfg.Idle = 10 * time.Second
	}
	if cfg.JobIdle <= 0 {
		cfg.JobIdle = DefaultJobIdle
	}
	if cfg.ResumeIdle <= 0 {
		cfg.ResumeIdle = DefaultResumeIdle
	}
	cfg.ResumeIdle = max(cfg.ResumeIdle, cfg.Idle)
	if cfg.RetainedDeltas <= 0 {
		cfg.RetainedDeltas = 4096
	}
	if cfg.MaxOperations <= 0 {
		cfg.MaxOperations = 8
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	ctx, stop := context.WithCancel(context.Background())
	requests := listen.NewRequestTable()
	p := &Provider{requests: requests, checkedLists: bydigest.New[*checkedList](requests.CallerShareBytes()), listLengths: bydigest.New[listLength](requests.CallerShareBytes()), speeds: OpenSpeedBook(cfg.SpeedsPath), cfg: cfg, hostedHTTP: hostedHTTP, hostedSingleSend: cfg.SingleSend, ops: map[string]*operation{},
		pendingStarts: map[*operation]struct{}{},
		pendingModels: map[string]int{}, pendingSubjects: map[Subject]int{}, ctx: ctx, stop: stop, done: make(chan struct{}), watchKick: make(chan struct{}, 1),
		forgotten: watch.NewGate(forgottenWaiters)}
	var err error
	p.chat3History, err = newChat3History(cfg.Retention, cfg.MaxOperations, cfg.RetainedDeltas)
	if err != nil {
		stop()
		return nil, err
	}
	if cfg.ChatLogicalOwner != "" {
		if err := p.chat3History.bindOwner(cfg.ChatLogicalOwner); err != nil {
			stop()
			return nil, err
		}
	}
	go p.watch()
	if cfg.Resume != nil {
		p.runs.Add(1)
		go func() {
			defer p.runs.Done()
			for {
				select {
				case <-cfg.Resume:
					p.interruptSleep()
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	return p, nil
}

// interruptSleep tells every running operation that the computer resumed.
func (p *Provider) interruptSleep() {
	p.mu.Lock()
	ops := make([]*operation, 0, len(p.ops))
	for _, op := range p.ops {
		ops = append(ops, op)
	}
	p.mu.Unlock()
	for _, op := range ops {
		op.interruptSleep()
	}
}

// validateEngineHosts refuses an image, transcription or speech engine set
// without the router declaration it serves, a declaration set without its
// engine, and a declaration the router does not hold. Dispatch matches the
// routed host to the engine's declaration by pointer, so each of these would
// refuse every request of that profile: a router without the declaration
// answers no_host "router:not-here", which is what pytorchd's image service
// answered from 2026-10-02 until 2026-11-09.
func validateEngineHosts(cfg *Config) error {
	hosts := cfg.Router.Hosts()
	check := func(profile string, engine bool, host *router.Host) error {
		switch {
		case !engine && host == nil:
			return nil
		case host == nil:
			return fmt.Errorf("inference: the %s engine needs the router host it serves", profile)
		case !engine:
			return fmt.Errorf("inference: the %s engine host %q has no engine", profile, host.Name)
		case !slices.Contains(hosts, host):
			return fmt.Errorf("inference: the %s engine host %q is not a host of the provider's router", profile, host.Name)
		}
		return nil
	}
	return errors.Join(
		check("image", cfg.ImageEngine != nil, cfg.ImageEngineHost),
		check("transcription", cfg.TranscriptionEngine != nil, cfg.TranscriptionEngineHost),
		check("speech", cfg.SpeechEngine != nil, cfg.SpeechEngineHost),
	)
}

// Close cancels every unended operation, waits for their upstream requests to
// close, stops the watchdog, and waits for the speed file's last write.
func (p *Provider) Close() error {
	p.mu.Lock()
	p.stop()
	p.mu.Unlock()
	<-p.done
	p.runs.Wait()
	p.speeds.Flush()
	return nil
}

func (p *Provider) report(err error) {
	if err != nil && p.cfg.OnError != nil {
		p.cfg.OnError(err)
	}
}

func (p *Provider) record(r Record) {
	p.noteSpeed(r)
	if p.cfg.Record != nil {
		p.cfg.Record(r)
	}
}

// Admission bounds this provider reports.
func (p *Provider) bounds(a *wire.Admission) {
	a.RetentionMs = p.cfg.Retention.Milliseconds()
	a.IdleMs = p.cfg.Idle.Milliseconds()
	a.RetainedDeltas = int64(p.cfg.RetainedDeltas)
}

// DefaultJobIdle is Config.JobIdle when none is configured: it outlasts a
// runtime restart and bounds the engine time an abandoned job holds.
const DefaultJobIdle = 10 * time.Minute

// DefaultResumeIdle is Config.ResumeIdle when none is configured: it covers
// an agent's turn between a "working" answer and its resume call, and bounds
// the engine time an abandoned handle holds.
const DefaultResumeIdle = 5 * time.Minute

// limits are op's idle and retention times. An operation a durable job owns
// waits JobIdle for its runtime's next Observe and stays observable at least
// as long after it ends, so a runtime restart shorter than JobIdle finds it
// running or ended (INF-G5). An operation whose caller's last Observe
// returned its page before the end waits ResumeIdle for the caller's next
// Observe and stays observable as long after it ends (INF-Q3). An operation
// whose caller left in the middle of an Observe, and a live session, waits
// Idle.
func (p *Provider) limits(op *operation) (idle, retention time.Duration) {
	switch {
	case op.job != "":
		return p.cfg.JobIdle, max(p.cfg.Retention, p.cfg.JobIdle)
	case op.profile != router.ProfileLive && op.isResumable():
		return p.cfg.ResumeIdle, max(p.cfg.Retention, p.cfg.ResumeIdle)
	}
	return p.cfg.Idle, p.cfg.Retention
}

// jobOperation is subject's unended operation for profile that job owns, or
// nil. A runtime that lost a Start reply sends the same Start again; the
// provider answers with this operation and runs the work once (INF-G5).
func (p *Provider) jobOperation(subject Subject, profile, job string) *operation {
	if job == "" {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, op := range p.ops {
		if op.job == job && op.subject == subject && op.profile == profile && !op.isEnded() {
			return op
		}
	}
	return nil
}

// admitStartOutcome is the Start outcome for a false Admit answer: the
// provider's own word, `not_permitted` reading as that outcome and every
// other word reading as `unavailable`.
func admitStartOutcome(reason string) wire.StartOutcome {
	if reason == "not_permitted" {
		return wire.StartOutcomeNotPermitted
	}
	return wire.StartOutcomeUnavailable
}

func refusal(outcome wire.StartOutcome, reason string) wire.Admission {
	if strings.HasPrefix(reason, integrationUpdatePrefix) {
		outcome = wire.StartOutcomeUnavailable
	}
	return wire.Admission{Outcome: outcome, Reason: reason}
}

// Start admits one request for subject in the contract's order (INF-A2) and
// begins its upstream request. Nothing leaves the service before every check
// passes.
func (p *Provider) Start(ctx context.Context, subject Subject, req wire.Request) wire.Admission {
	return p.start(ctx, subject, req, nil)
}

type selectedRoute struct {
	host      *router.Host
	model     string
	bindingID string
	note      selectionNote
	// hostVoice is true for a speech route whose alias lists no voice, on
	// which an empty voice asks the host for its default.
	hostVoice bool
}

// noteOf is the selection a route carries. An explicit request records the
// model it asked for as preferred, with the explicit_model reason.
func noteOf(selected *selectedRoute, asked string) selectionNote {
	if selected == nil {
		if asked == "" {
			return selectionNote{}
		}
		return selectionNote{preferred: asked, reason: wire.SelectionReasonExplicitModel}
	}
	return selected.note
}

func (p *Provider) start(ctx context.Context, subject Subject, req wire.Request, selected *selectedRoute) wire.Admission {
	started := p.cfg.Now()
	via := routeOf(ctx)
	extensions := separateExtensions(ctx, req.Extensions, req.RequiredExtensions)
	via.claim = extensions.claim
	refuse := func(outcome wire.StartOutcome, reason string, host *router.Host, model string) wire.Admission {
		r := Record{Route: via.name, Rung: via.rung, Account: subject.Account, Program: subject.Program, Model: req.Model, Family: familyOf(req.Model),
			Credential: req.Credential, Outcome: outcome.String(), Reason: reason, WallMS: p.cfg.Now().Sub(started).Milliseconds(), Domain: via.domain, Claim: via.claim}
		if state, _ := ctx.Value(chat3RunKey{}).(*chat3Run); state != nil {
			r.ChatVersion = state.version
		}
		noteOf(selected, req.Model).apply(&r)
		if host != nil {
			r.Host, r.Model, r.Placement = host.Name, model, servedPlace(host)
			if host.Wire == router.WireRemote {
				r.Domain = host.Domain
			}
		}
		if p.cfg.Ceilings != nil && req.Credential != "" {
			r.Ceiling = p.cfg.Ceilings.State(req.Credential)
		}
		p.record(r)
		return refusal(outcome, reason)
	}
	if subject.Account == "" || subject.Program == "" {
		return refuse(wire.StartOutcomeForbidden, "caller", nil, "")
	}
	if reason := validateWith(req, ctx.Value(chat3RunKey{}) != nil, chat3HasLists(ctx)); reason != "" {
		return refuse(wire.StartOutcomeInvalid, reason, nil, "")
	}
	if extensions.required != "" {
		return refuse(wire.StartOutcomeUnsupportedFeature, "extension:"+extensions.required, nil, "")
	}
	chat3, _ := ctx.Value(chat3RunKey{}).(*chat3Run)
	conversation, noRetention := "", false
	if chat3 != nil {
		conversation = chat3.request.Conversation
		noRetention = chat3NoRetention(chat3.request.Content.Guarantees)
	}
	cacheBinding, cacheReason := receivedChatCacheBinding(ctx, subject, req.Extensions, conversation, noRetention)
	if cacheReason != "" {
		return refuse(wire.StartOutcomeInvalid, cacheReason, nil, "")
	}
	if chat3 == nil {
		// Published legacy calls gain no new persisted-cache permission.
		cacheBinding.persist = false
	}
	req.Extensions = extensions.vendor
	var host *router.Host
	var model, reason string
	if selected != nil {
		if selected.host == nil || selected.bindingID != selected.host.BindingID || !p.selectedHostCurrent(selected.host) {
			return refuse(wire.StartOutcomeNoHost, "selection:provider_stale", nil, "")
		}
		host, model = selected.host, selected.model
	} else {
		host, model, reason = p.pick(ctx, req.Model, requestGuaranteeWords(req.Guarantees), req.Credential, router.ProfileChat)
	}
	if host == nil {
		if reason == "router:unavailable" {
			return refuse(wire.StartOutcomeUnavailable, reason, nil, "")
		}
		return refuse(wire.StartOutcomeNoHost, reason, nil, "")
	}
	upstream, reason := p.admittedHTTP(ctx, host, false)
	if reason != "" {
		return refuse(wire.StartOutcomeNoHost, reason, host, model)
	}
	// A call admitted under the host's declared credential is recorded and
	// limited under that name (INF-W5).
	if req.Credential == "" && host.Hosted && declaredCredential(ctx) {
		req.Credential = host.Credential
	}
	adapter := adapterFor(host.Wire)
	if host.Wire == "" {
		adapter = adapterFor(router.WireOpenAICompatible)
	}
	if adapter == nil {
		return refuse(wire.StartOutcomeUnsupportedFeature, "wire:"+host.Wire, host, model)
	}
	// An extension the model itself states it takes is supported whatever
	// the wire's or the registration's own inventory names (ruling, native
	// pass-through (a)); any other required key is judged by those.
	caps := p.modelCapabilities(host, model)
	if chat3 != nil {
		if reason := chat3Supported(host, caps, chat3.request); reason != "" {
			return refuse(wire.StartOutcomeUnsupportedFeature, reason, host, model)
		}
		chat3.strictTools = caps != nil && caps.ToolsStrict != nil && *caps.ToolsStrict
		if FreeCapacityAdmission(ctx) && host.Wire != router.WireNative && host.Wire != router.WireRemote && !p.supportsFreeCapacity() {
			return refuse(wire.StartOutcomeUnsupportedFeature, "guarantee:free-capacity", host, model)
		}
	}
	modelRequired := req
	modelRequired.RequiredExtensions = requiredBeyondModel(caps, req.RequiredExtensions)
	if _, marked := req.Extensions[anthropicCacheExtension]; marked && chat3 != nil && host.Wire == router.WireAnthropicMessages {
		remaining := slices.Clone(modelRequired.RequiredExtensions)
		modelRequired.RequiredExtensions = slices.DeleteFunc(remaining, func(key string) bool { return key == anthropicCacheExtension })
	}
	if reason := adapter.unsupported(modelRequired); reason != "" {
		return refuse(wire.StartOutcomeUnsupportedFeature, reason, host, model)
	}
	if host.Wire == router.WireNative || host.Wire == router.WireRemote {
		if reason := unsupportedSelectedExtensions(host, router.ProfileChat, modelRequired.RequiredExtensions); reason != "" {
			return refuse(wire.StartOutcomeUnsupportedFeature, reason, host, model)
		}
	}
	// A hosted chat@3 or chat@4 Start holds its key before the spend
	// question and before its credential is applied. A selection that
	// tries another route keeps the key it holds.
	if chat3 != nil && host.Hosted && chat3.history == nil {
		if a, settled := p.reserveChat3(ctx, subject, chat3); settled {
			return a
		}
	}
	var frame *listen.FramedCall
	if chat3 != nil {
		frame, chat3.startFrame = chat3.startFrame, nil
	}
	canWait := chat3 != nil && (chat3.operationCaller.read != nil || frame != nil) && !host.Hosted && host.BindingID != "" && host.Wire != router.WireRemote
	canAwaitRights := canWait && host.Wire != router.WireNative
	var activation *chatActivation
	if canWait && host.Wire == router.WireNative {
		activation = &chatActivation{}
	}
	awaitDecision := canAwaitRights || activation == nil
	firstWait := true
decide:
	for {
		word, err := p.decideSelectedHostForStart(ctx, subject, host, awaitDecision, activation, nil)
		wait, waitingRights := err.(chatRightsUnavailable)
		activate := activation.available()
		if activation != nil && (activation.wait != nil || activation.recheck != nil) && !activate {
			return refuse(wire.StartOutcomeUnavailable, "activation:unavailable", host, model)
		}
		canStartActivation := activate && err == nil && word == rightsclient.DecisionOutcomePermitted.String()
		canWaitForRights := waitingRights && (canAwaitRights || activate)
		if ctx.Err() == nil && (canWaitForRights || canStartActivation) {
			id, err := operationID()
			if err != nil {
				p.report(err)
				return refuse(wire.StartOutcomeUnavailable, "capacity", host, model)
			}
			op := newOperation(id, subject, host, model, "", p.cfg.RetainedDeltas, started)
			op.chat3, op.cache, op.route, op.selection = chat3, cacheBinding, via, noteOf(selected, req.Model)
			if activate {
				chat3.activation = activation
			}
			op.inputs = imagePartDigests(req)
			if chat3 != nil {
				chat3.stored = chat3StoredOf(ctx, p, subject, chat3.request, host)
				op.inputs = append(op.inputs, chat3NamedText(chat3.request, nil)...)
			}
			var start startAdmission
			defer p.releaseStart(&start)
			runCtx := p.prepareStart(ctx, &start, op)
			a := p.acceptAuthorizingChat(ctx, runCtx, &start, req, wait, adapter, frame)
			if a.Outcome == wire.StartOutcomeAccepted || chat3.admission != nil {
				return a
			}
			return refuse(a.Outcome, a.Reason, host, model)
		}
		if waitingRights && ctx.Err() == nil && !canWaitForRights {
			if !wait.AwaitRightsChange(ctx, firstWait, nil) {
				reason := "rights recovery ended"
				if cause := ctx.Err(); cause != nil {
					reason = cause.Error()
				}
				p.report(fmt.Errorf("inference: chat start on host %s ended rights:unavailable while waiting for the host binding: %s", host.Name, reason))
				return refuse(wire.StartOutcomeUnavailable, "rights:unavailable", host, model)
			}
			firstWait = false
			continue
		}
		if err != nil || ctx.Err() != nil {
			if err != nil {
				p.report(err)
			}
			if cause := ctx.Err(); cause != nil {
				p.report(fmt.Errorf("inference: chat start on host %s ended rights:unavailable: %s", host.Name, cause))
			}
			return refuse(wire.StartOutcomeUnavailable, "rights:unavailable", host, model)
		}
		outcome, _ := rightsclient.ParseDecisionOutcome(word)
		switch {
		case outcome == rightsclient.DecisionOutcomePermitted:
			break decide
		case enforce.Evaluated(outcome):
			if outcome == rightsclient.DecisionOutcomeNotGranted && len(imagePartDigests(req)) > 0 {
				p.askInput(ctx, subject, InputImage)
			}
			return refuse(wire.StartOutcomeNotPermitted, "rights:"+word, host, model)
		default:
			p.report(fmt.Errorf("inference: chat start on host %s ended rights:unavailable: decision %q", host.Name, word))
			return refuse(wire.StartOutcomeUnavailable, "rights:unavailable", host, model)
		}
	}
	if p.active(subject) >= p.cfg.MaxOperations {
		return refuse(wire.StartOutcomeExhausted, "capacity", host, model)
	}
	inputs := req
	if chat3 != nil {
		chat3.stored = chat3StoredOf(ctx, p, subject, chat3.request, host)
		// The hold lasts until the operation names the lists, or the refusal.
		defer chat3.stored.endHold()
		defer func() {
			if !chat3.accepted {
				chat3.releaseTools()
			}
		}()
		var outcome wire.StartOutcome
		if inputs, outcome, reason = chat3.checkStored(ctx, req); reason != "" {
			return refuse(outcome, reason, host, model)
		}
	}
	var pictures *chat3StoredSource
	if chat3 != nil {
		pictures = chat3.stored
	}
	images, releaseImages, inputOutcome, inputReason := p.prepareChatImages(ctx, subject, inputs, host, caps, chat3 != nil, pictures)
	accepted := false
	defer func() {
		if !accepted {
			releaseImages()
		}
	}()
	if inputReason != "" {
		if inputReason == chatImageReadForbidden {
			p.askInput(ctx, subject, InputImage)
		}
		return refuse(inputOutcome, inputReason, host, model)
	}
	credential := ""
	if host.Hosted {
		credential = host.Credential
	}
	// A remote runtime holds, applies and limits its own credential.
	remote := host.Wire == router.WireRemote
	if credential != "" && p.cfg.Ceilings != nil && !remote {
		if reason := p.cfg.Ceilings.budgetRefusal(credential, subject, host); reason != "" {
			return refuse(budgetStartOutcome(reason), reason, host, model)
		}
	}
	var start startAdmission
	defer p.releaseStart(&start)
	if credential != "" && !remote {
		var outcome string
		start.headers, outcome = p.cfg.Apply(ctx, subject, Contract, credential, router.Target(host.Base))
		switch outcome {
		case "applied":
		case "unavailable", "":
			return refuse(wire.StartOutcomeUnavailable, "credential:unavailable:"+credential, host, model)
		default:
			return refuse(wire.StartOutcomeNotPermitted, "credential:"+outcome+":"+credential, host, model)
		}
	}
	id, err := operationID()
	if err != nil {
		p.report(err)
		return refuse(wire.StartOutcomeUnavailable, "capacity", host, model)
	}
	op := newOperation(id, subject, host, model, credential, p.cfg.RetainedDeltas, started)
	op.http = upstream
	op.chat3 = chat3
	op.cache = cacheBinding
	op.route, op.remote, op.selection = via, remote, noteOf(selected, req.Model)
	op.inputs = imagePartDigests(inputs)
	if chat3 != nil {
		op.inputs = append(op.inputs, chat3NamedText(chat3.request, chat3.stored)...)
	}
	op.checked = true
	runCtx := p.prepareStart(ctx, &start, op)
	if outcome, reason := p.admitStart(ctx, &start); outcome != wire.StartOutcomeAccepted {
		return refuse(outcome, reason, host, model)
	}
	if chat3 != nil {
		owner, outcome, reason := p.commitChat3(ctx, &start, chat3)
		if !owner {
			if outcome != wire.StartOutcomeAccepted {
				chat3.admission = nil
				return refuse(outcome, reason, host, model)
			}
			return wire.Admission{Outcome: wire.StartOutcomeUnavailable, Reason: "history:resolved"}
		}
	}
	if outcome, admitReason := p.admitOperationWithActivity(ctx, op, start.activity); outcome != wire.StartOutcomeAccepted {
		return refuse(outcome, admitReason, host, model)
	}
	start.accepted = true
	if chat3 != nil {
		chat3.accepted = true
	}
	op.releaseRequest = keepRequest(ctx)
	op.holdRequest(releaseImages)
	accepted = true
	go p.run(runCtx, op, adapter, req, images, start.headers)
	a := wire.Admission{Outcome: wire.StartOutcomeAccepted, Operation: id, Host: host.Name, Model: model}
	p.bounds(&a)
	return a
}

// prepareChatImages checks the pictures req names. A body that writes each
// picture as it reads it again holds none; otherwise each picture is charged
// to the caller's share before it is read into memory (inputCharge), until
// release runs.
func (p *Provider) prepareChatImages(ctx context.Context, subject Subject, req wire.Request, host *router.Host, caps *router.ModelCapabilities, chat3 bool, pictures *chat3StoredSource) (images map[string][]byte, release func(), outcome wire.StartOutcome, reason string) {
	release = func() {}
	// Report selected-model capability only after the caller can use its host.
	if chat3 && !host.Hosted && caps != nil && slices.Equal(caps.Input, []string{"text"}) && len(imagePartDigests(req)) > 0 {
		return nil, release, wire.StartOutcomeUnsupportedFeature, "feature:" + FeatureVision
	}
	if host.Wire == router.WireRemote {
		return nil, release, wire.StartOutcomeAccepted, ""
	}
	if pictures != nil && pictures.pictures != nil {
		// The body writes each picture as it reads it again.
		outcome, reason := pictures.checkPictures(ctx, req)
		return nil, release, outcome, reason
	}
	charge := p.chargeInputs(ctx)
	if images, outcome, reason = p.resolveImages(ctx, subject, req, charge); reason != "" {
		charge.release()
		return nil, release, outcome, reason
	}
	return images, charge.release, outcome, ""
}

func operationID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "op-" + hex.EncodeToString(b[:]), nil
}

func (p *Provider) active(subject Subject) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, op := range p.ops {
		if op.subject == subject && op.usesStartCapacity() {
			n++
		}
	}
	return n
}

// HasBindingOperations reports whether an operation selected from bindingID is
// still active or retained for observation. Service endpoint lifecycle uses it
// to keep a withdrawn generation reachable only for its existing operations.
func (p *Provider) HasBindingOperations(bindingID string) bool {
	if bindingID == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, op := range p.ops {
		if op.bindingID == bindingID || op.bindingID == "" && op.host != nil && op.host.BindingID == bindingID {
			return true
		}
	}
	return false
}

// forgottenWaiters bounds AwaitBindingOperations waits; a service endpoint
// lifecycle holds at most one per withdrawn binding.
const forgottenWaiters = 256

// forgottenGate is the gate AwaitBindingOperations waits on; a Provider made
// without New gets one on first use.
func (p *Provider) forgottenGate() *watch.Gate {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.forgotten == nil {
		p.forgotten = watch.NewGate(forgottenWaiters)
	}
	return p.forgotten
}

// ErrProviderClosed ends a wait the provider's Close cut short.
var ErrProviderClosed = errors.New("inference: the provider is closed")

// AwaitBindingOperations waits until no operation selected from bindingID is
// active or retained for observation (HasBindingOperations), or ctx ends. It
// reads again each time the provider forgets an operation, and at no other
// moment.
func (p *Provider) AwaitBindingOperations(ctx context.Context, bindingID string) error {
	for {
		outcome, err := p.forgottenGate().Wait(ctx, watch.MaxWait, watch.Probe{
			Read:    func() (bool, error) { return !p.HasBindingOperations(bindingID), nil },
			Recheck: func() error { return nil },
		})
		switch {
		case err != nil:
			return err
		case outcome == watch.Answered:
			return nil
		case outcome == watch.Failed:
			return ErrProviderClosed
		case outcome == watch.Busy:
			return errors.New("inference: too many waits for withdrawn bindings")
		}
	}
}

// ActiveForModel reports whether a model admission is in progress or an
// operation for model is still active or retained for observation. A provider
// whose Admit hook loads model as an object uses it to protect the resident
// across the hook and until the operation has fully ended and aged out of
// retention (INF-A5).
func (p *Provider) ActiveForModel(model string) bool {
	if model == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pendingModels[model] > 0 {
		return true
	}
	for _, op := range p.ops {
		if op.model == model {
			return true
		}
	}
	return false
}

// InFlightForModel counts model's admissions in progress and its operations
// whose run has not returned. An operation whose run returned and which is
// kept only for observation is not counted: its reply no longer needs the
// engine. A provider's yield waits for this count to reach its next request
// boundary (resource CONTRACT.md RES-L3), while ActiveForModel keeps the
// idle clock.
func (p *Provider) InFlightForModel(model string) int {
	if model == "" {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	n := p.pendingModels[model]
	for _, op := range p.ops {
		if op.model != model {
			continue
		}
		select {
		case <-op.finished:
		default:
			n++
		}
	}
	return n
}

// PairedConsent is the sending side's answer for one paired runtime: whether
// requests from here may run there by default.
type PairedConsent int

const (
	// PairedRefused admits no request without hosted-allowed@1.
	PairedRefused PairedConsent = iota
	// PairedAllowed admits requests without local-only@1.
	PairedAllowed
	// PairedUnasked is a pairing made before the consent existed; the first
	// request that would go there asks.
	PairedUnasked
)

// integrationUpdatePrefix starts the reason of a call whose only provider
// comes with an installed integration that waits for its update.
const integrationUpdatePrefix = "integration_update:"

type integrationWaitKey struct{}

// withoutIntegrationWait marks a selection that must not wait for an
// integration's update: a job plans on a context with no caller deadline and
// answers unavailable at once, so its caller can cancel it while it waits.
func withoutIntegrationWait(ctx context.Context) context.Context {
	return context.WithValue(ctx, integrationWaitKey{}, true)
}

// IntegrationWaitAllowed reports whether a selection on ctx may wait for an
// integration's update; AwaitIntegration answers at once when it may not.
func IntegrationWaitAllowed(ctx context.Context) bool {
	refused, _ := ctx.Value(integrationWaitKey{}).(bool)
	return !refused
}

// pick selects a host serving profile through the router within the request's
// guarantees and credential. The router ranks competing hosted servers by the
// standing of the caller ctx carries (router.RouteFor).
func (p *Provider) pick(ctx context.Context, model string, guarantees []string, credential, profile string) (*router.Host, string, string) {
	return p.pickAmong(ctx, model, guarantees, credential, profile, nil)
}

// pickAmong applies an optional host predicate to the router's allowance.
// The router keeps its usual ranking and shared discovery.
func (p *Provider) pickAmong(ctx context.Context, model string, guarantees []string, credential, profile string, eligible func(*router.Host) bool) (*router.Host, string, string) {
	for {
		renewed := p.cfg.Router.Renewed()
		hosts := p.cfg.Router.Hosts()
		host, name, reason := p.pickFrom(ctx, hosts, model, guarantees, credential, profile, eligible)
		switch reason {
		case "router:" + router.NotOnDisk, "router:" + router.NoHost, "router:" + router.Unservable:
			// Each says that no listed host serves the model. That holds
			// only for a complete roster.
		default:
			return host, name, reason
		}
		// No survey or provider lock crosses the registry wait. Rebuild the
		// allowance if publication raced even the first read of the roster.
		if await := p.cfg.AwaitHostPublication; await != nil {
			retry, err := await(ctx)
			if err != nil || ctx.Err() != nil {
				return nil, "", "router:unavailable"
			}
			if retry || !slices.Equal(hosts, p.cfg.Router.Hosts()) {
				continue
			}
		}
		if p.cfg.Waiting != nil && reason != "router:"+router.Unservable {
			if why := p.cfg.Waiting(ctx, model, profile); why != "" {
				return nil, "", why
			}
		}
		if await := p.cfg.AwaitIntegration; await != nil {
			retry, why := await(ctx, profile, renewed)
			if retry {
				continue
			}
			if why != "" {
				return nil, "", why
			}
		}
		return nil, "", reason
	}
}

func (p *Provider) pickFrom(ctx context.Context, hosts []*router.Host, model string, guarantees []string, credential, profile string, eligible func(*router.Host) bool) (*router.Host, string, string) {
	hosted := false
	localOnly := false
	for _, g := range guarantees {
		if g == GuaranteeHosted {
			hosted = true
		}
		if g == GuaranteeLocalOnly {
			localOnly = true
		}
	}
	placement := executionPlacementOf(ctx)
	declared := declaredCredential(ctx)
	binding, pinned := ctx.Value(executionBindingKey{}).(ExecutionBinding)
	if placement == ExecutionRemote && localOnly {
		return nil, "", "placement:remote"
	}
	allowed := []string{}
	byName := map[string]*router.Host{}
	unasked := map[string]bool{}
	for _, h := range hosts {
		if !h.Servable() {
			continue
		}
		if pinned && (h.Name != binding.Host || h.BindingID == "" || h.BindingID != binding.BindingID) {
			continue
		}
		if placement == ExecutionLocal && h.Hosted || placement == ExecutionRemote && !h.Hosted {
			continue
		}
		if leaf, _ := ctx.Value(leafExecutionKey{}).(bool); leaf && (h.Wire == router.WireNative || h.Wire == router.WireRemote) {
			continue
		}
		if eligible != nil && !eligible(h) {
			continue
		}
		switch {
		case !h.Hosted, hosted && (h.Credential == credential || credential == "" && declared):
			allowed = append(allowed, h.Name)
			byName[h.Name] = h
		case h.Wire == router.WireRemote && !localOnly && p.cfg.PairedReach != nil:
			// The person's paired runtime serves after this machine.
			switch p.cfg.PairedReach(ctx, h, false) {
			case PairedAllowed:
				allowed = append(allowed, h.Name)
				byName[h.Name] = h
			case PairedUnasked:
				allowed = append(allowed, h.Name)
				byName[h.Name] = h
				unasked[h.Name] = true
			}
		}
	}
	fresh := false
	p.survey.Lock()
	if now := p.cfg.Now(); p.cfg.SurveyAge > 0 && now.Sub(p.surveyed) >= p.cfg.SurveyAge {
		fresh, p.surveyed = true, now
	}
	// An empty allowance refuses every host. A nil Hosts field would allow
	// all hosts, including the ones the planner excluded.
	if len(allowed) == 0 {
		ctx = p.cfg.Router.CommittedReadContext(ctx)
	}
	d, states, err := p.cfg.Router.RouteWithHostStates(ctx, router.Request{Model: model, Fresh: fresh, Hosts: &allowed, Profile: profile})
	p.survey.Unlock()
	if err != nil {
		return nil, "", "router:unavailable"
	}
	// A pairing made before the sending side's consent asks once, at the
	// first request that would go there; a refusal routes again without it.
	for unasked[d.Host] {
		delete(unasked, d.Host)
		if p.cfg.PairedReach(ctx, byName[d.Host], true) == PairedAllowed {
			break
		}
		delete(byName, d.Host)
		allowed = slices.DeleteFunc(allowed, func(name string) bool { return name == d.Host })
		if len(allowed) == 0 {
			ctx = p.cfg.Router.CommittedReadContext(ctx)
		}
		if d, states, err = p.cfg.Router.RouteWithHostStates(ctx, router.Request{Model: model, Hosts: &allowed, Profile: profile}); err != nil {
			return nil, "", "router:unavailable"
		}
	}
	switch d.Verdict {
	case router.Resident, router.WouldLoad, router.Hosted:
		if h := byName[d.Host]; h != nil {
			if pinned && (h.Name != binding.Host || h.BindingID != binding.BindingID) {
				return nil, "", "binding:stale"
			}
			return h, d.Model, ""
		}
	}
	if reason := unverifiedEngineReason(d, states, byName, profile); reason != "" {
		return nil, "", reason
	}
	if reason := unavailableHostReason(d, byName); reason != "" {
		return nil, "", reason
	}
	return nil, "", "router:" + d.Verdict
}

// unavailableHostReason is the reason word of a permitted host that has the
// model and cannot serve now (router Host.Unavailable), such as a provider
// stopped after failed starts, when no other host took the request; "" when
// none. The first such host in name order answers.
func unavailableHostReason(decision *router.Decision, eligible map[string]*router.Host) string {
	if decision.Verdict != router.NoHost && decision.Verdict != router.NotOnDisk && decision.Verdict != router.Unservable {
		return ""
	}
	names := slices.Clone(decision.InstalledOn)
	sort.Strings(names)
	for _, name := range names {
		if host := eligible[name]; host != nil {
			if reason := host.UnavailableReason(); reason != "" {
				return reason
			}
		}
	}
	return ""
}

// The receiving router snapshot owns this cause. Only the same request's
// permitted, placement-filtered and pinned local hosts can name its refusal.
func unverifiedEngineReason(decision *router.Decision, states []router.HostState, eligible map[string]*router.Host, profile string) string {
	if decision.Authorised == nil || decision.Verdict != router.NoHost && decision.Verdict != router.NotOnDisk {
		return ""
	}
	var names []string
	for _, state := range states {
		host := eligible[state.Host]
		if host == nil || host.Name == "" || len(host.Name) > 64 || host.Hosted || host.Wire == router.WireNative || host.Wire == router.WireRemote || state.Up ||
			!slices.Contains(*decision.Authorised, host.Name) || !slices.Contains(host.HostProfiles(), profile) ||
			state.AvailabilityCause != router.AvailabilityConfiguration || state.Why != "engine:unverified:"+host.Name {
			continue
		}
		names = append(names, host.Name)
	}
	if len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	return "engine:unverified:" + names[0]
}

// Observe reads a bounded page of subject's operation from cursor, waiting up
// to waitMS for a first delta. ctx ends the wait when the caller disconnects.
func (p *Provider) Observe(ctx context.Context, subject Subject, id string, cursor, maxDeltas, maxBytes, waitMS int64) wire.DeltaPage {
	return p.observeProfile(ctx, subject, id, router.ProfileChat, cursor, maxDeltas, maxBytes, waitMS)
}

func (p *Provider) observeProfile(ctx context.Context, subject Subject, id, profile string, cursor, maxDeltas, maxBytes, waitMS int64) (page wire.DeltaPage) {
	refused := func(outcome wire.PageOutcome) wire.DeltaPage {
		return wire.DeltaPage{Outcome: outcome, Deltas: []wire.Delta{}, Next: cursor}
	}
	if subject.Account == "" || subject.Program == "" {
		return refused(wire.PageOutcomeForbidden)
	}
	if maxDeltas < 1 || maxDeltas > 256 || maxBytes < 1 || maxBytes > 65536 || waitMS < 0 || waitMS > 30000 || cursor < 0 || len(id) == 0 || len(id) > 128 {
		return refused(wire.PageOutcomeInvalid)
	}
	op := p.visibleProfile(subject, id, profile)
	if op == nil || op.chat3 != nil {
		return refused(wire.PageOutcomeUnknown)
	}
	op.observeBegin()
	// A caller still connected when its page returns holds the handle and
	// may resume after its own pause; one that left mid-wait has gone.
	defer func() { p.observeEnd(op, ctx.Err() == nil && !page.AtEnd) }()
	return op.pageChecked(ctx, cursor, maxDeltas, maxBytes, time.Duration(waitMS)*time.Millisecond, func() error {
		if p.visibleProfile(subject, id, profile) != op {
			return errors.New("operation no longer visible")
		}
		return nil
	})
}

// Cancel stops subject's operation and closes its upstream request. It waits
// within ctx, the caller's context, for the operation to finish stopping, and
// answers unavailable when ctx ends first; the stop stands either way. A
// cleanup path whose caller has gone passes that caller's ended context and
// waits for nothing.
func (p *Provider) Cancel(ctx context.Context, subject Subject, id string) wire.Cancellation {
	if op := p.visible(subject, id); op != nil && op.chat3 != nil {
		return wire.Cancellation{Outcome: wire.CancelOutcomeUnknown}
	}
	return p.cancelProfile(ctx, subject, id, router.ProfileChat)
}

func (p *Provider) cancelProfile(ctx context.Context, subject Subject, id, profile string) wire.Cancellation {
	if subject.Account == "" || subject.Program == "" {
		return wire.Cancellation{Outcome: wire.CancelOutcomeForbidden}
	}
	if len(id) == 0 || len(id) > 128 {
		return wire.Cancellation{Outcome: wire.CancelOutcomeInvalid}
	}
	op := p.visibleProfile(subject, id, profile)
	if op == nil {
		return wire.Cancellation{Outcome: wire.CancelOutcomeUnknown}
	}
	if result, ended := op.cancellationResult(false); ended {
		return result
	}
	stopped := op.stop("cancel")
	if stopped && op.chat3 != nil {
		p.refreshNativeChatCaller(ctx, op)
	}
	select {
	case <-op.finished:
	case <-ctx.Done():
		return wire.Cancellation{Outcome: wire.CancelOutcomeUnavailable}
	}
	result, _ := op.cancellationResult(stopped)
	return result
}

func (p *Provider) visible(subject Subject, id string) *operation {
	return p.visibleProfile(subject, id, router.ProfileChat)
}

func (p *Provider) visibleProfile(subject Subject, id, profile string) *operation {
	p.mu.Lock()
	defer p.mu.Unlock()
	op := p.ops[id]
	if op == nil || op.subject != subject || op.profile != profile {
		return nil
	}
	return op
}

// observeEnd ends one Observe of op. An Observe that leaves op no longer
// resumable shortens its idle and retention limits, so it wakes the watch to
// take the earlier deadline.
func (p *Provider) observeEnd(op *operation, resumable bool) {
	if op.observeEnd(p.cfg.Now(), resumable) {
		p.wakeWatch()
	}
}

// wakeWatch wakes the watch to take a newly admitted operation's deadlines.
func (p *Provider) wakeWatch() {
	select {
	case p.watchKick <- struct{}{}:
	default:
	}
}

// watch cancels idle operations and retires ended ones after retention. It
// sleeps until the soonest of those deadlines, and with no operation held it
// sleeps until one is admitted (wakeWatch). An Observe or an end moves a
// deadline later, never earlier, so the wake at the earlier one recomputes it;
// an Observe that ends resumability moves both earlier and wakes it.
// While an operation runs or awaits admission, the watch decides each again
// every standingInterval (INF-A6); that wake also takes an operation that
// ended meanwhile onto its retention.
func (p *Provider) watch() {
	defer close(p.done)
	defer func() { p.forgottenGate().Fail(ErrProviderClosed) }()
	var timer *time.Timer
	var wake <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	var standingAt time.Time
	for {
		var next time.Duration
		armed := false
		soon := func(wait time.Duration) {
			if !armed || wait < next {
				next, armed = wait, true
			}
		}
		now := p.cfg.Now()
		p.mu.Lock()
		running := len(p.pendingStarts) > 0
		forgot := false
		var idle []*operation
		ids := make([]string, 0, len(p.ops))
		for id := range p.ops {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			op := p.ops[id]
			idleLimit, retention := p.limits(op)
			if ended, at := op.endedAt(); ended {
				if left := retention - now.Sub(at); left > 0 {
					soon(left)
				} else {
					delete(p.ops, id)
					forgot = true
				}
				continue
			}
			running = true
			if left := idleLimit - op.idleSince(now); left > 0 {
				soon(left)
			} else {
				idle = append(idle, op)
			}
		}
		p.mu.Unlock()
		if forgot {
			p.forgottenGate().Advance()
		}
		for _, op := range idle {
			idleLimit, _ := p.limits(op)
			op.stopIdle(now, idleLimit)
		}
		if running {
			wall := time.Now()
			switch {
			case standingAt.IsZero():
				standingAt = wall.Add(standingInterval)
			case !wall.Before(standingAt):
				p.Recheck(p.ctx)
				standingAt = time.Now().Add(standingInterval)
			}
			soon(time.Until(standingAt))
		} else {
			standingAt = time.Time{}
		}
		if timer != nil {
			timer.Stop()
		}
		timer, wake = nil, nil
		if armed {
			timer = time.NewTimer(next)
			wake = timer.C
		}
		select {
		case <-p.ctx.Done():
			return
		case <-p.watchKick:
		case <-wake:
		}
	}
}
