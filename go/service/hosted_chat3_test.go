package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	router "github.com/openabstractions/abstraction-router/go"
)

// A hosted chat@3 Start held on the person's first-use question is accepted
// under the same key once the person answers yes. The Start reserves its key
// before the question; the refusal that holds it for the person releases the
// key, so the attempt after the yes reserves it again and runs, and the key's
// next Start replays that acceptance. A refusal kept under the key would be
// replayed instead.
func TestAHostedStartHeldOnAQuestionIsAcceptedAfterYes(t *testing.T) {
	if programProofUnavailable() {
		t.Skip("Program proof unavailable")
	}
	upstream, sent, mu := fakeUpstream(t, false)
	routes := router.New(router.NewHosted("openrouter", upstream.URL, router.WireOpenAICompatible, "openrouter"))
	routes.UseCredentials(func(context.Context, string, string, string) (map[string]string, error) { return nil, nil })
	var answered atomic.Bool
	var questions, applied atomic.Int32
	provider, err := inference.New(inference.Config{ChatLogicalOwner: "fixture-owner", Router: routes,
		Decide: func(ctx context.Context, _ inference.Subject, _, _ string) (string, error) {
			if answered.Load() {
				return "permitted", nil
			}
			questions.Add(1)
			inference.AskedFrom(ctx).Add("q-hosted-spend")
			return "not_granted", nil
		},
		Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
			applied.Add(1)
			return map[string]string{"Authorization": "Bearer fixture"}, "applied"
		}})
	if err != nil {
		t.Fatal(err)
	}
	endpoint := endpointFor(t)
	host, err := ListenForPlacement(endpoint, provider, inference.ExecutionRemote)
	if err != nil {
		provider.Close()
		t.Fatal(err)
	}
	host.ApplicationChatV3 = true
	// The person answers the question yes while the Start is held.
	host.AwaitQuestions = func(context.Context, inference.Subject, []string) (bool, error) {
		answered.Store(true)
		return true, nil
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- host.Serve(ctx) }()
	t.Cleanup(func() { stop(); <-done; provider.Close() })

	client := wire.NewChatV3Client(listen.FrameClient{Endpoint: endpoint, Server: fixtureServer(endpoint)}.WithDefaults(listen.DefaultFrameTimeout, MaxFrameBytes))
	window, err := client.GetHistoryWindow()
	if err != nil || window.Window == nil {
		t.Fatalf("history window: %+v %v", window, err)
	}
	request := wire.RequestV3{Identity: acceptance.RequestIdentity{Key: "held-on-a-question", HistoryEpoch: window.Window.HistoryEpoch},
		Target: wire.ChatTarget{Model: "anthropic/claude-sonnet-5"},
		Content: wire.ChatContent{Messages: []wire.ChatMessage{{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "hi"}}}},
			Guarantees: []wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}, Credential: "openrouter"}}
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("a hosted Start answered yes: %+v %v", a, err)
	}
	if questions.Load() != 1 || applied.Load() != 1 {
		t.Fatalf("%d questions and %d credential uses, want one of each", questions.Load(), applied.Load())
	}
	again, err := client.Start(request)
	if err != nil || again.Outcome != wire.ChatStartOutcomeAccepted || again.Request != a.Request {
		t.Fatalf("the key's next Start: %+v %v, want the replay of %s", again, err, a.Request)
	}
	if applied.Load() != 1 {
		t.Fatalf("the replay applied the credential again: %d uses", applied.Load())
	}
	for cursor, ended := int64(0), false; !ended; {
		page, err := client.Observe(a.Request, cursor, 256, 65536, 1000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observe: %+v %v", page, err)
		}
		cursor = page.Next
		for _, event := range page.Events {
			ended = ended || event.End != nil
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(*sent) != 1 {
		t.Fatalf("the host received %d requests, want 1", len(*sent))
	}
}

// hostedServed is one production inference host of placement over a hosted
// server, serving chat@1, chat@3 and chat@4, with the caller's complete
// right on that server when granted.
type hostedServed struct {
	*served
	transport listen.FrameClient
	ceilings  *inference.Ceilings
	mu        sync.Mutex
	consumers []string
	// posts counts the requests the hosted server received.
	posts func() int
}

func hostedServe(t *testing.T, placement inference.ExecutionPlacement, granted bool) *hostedServed {
	t.Helper()
	if programProofUnavailable() {
		t.Skip("Program proof unavailable")
	}
	up, auth, authMu := fakeUpstream(t, false)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	program := identity.CanonicalProgramPath(filepath.Clean(exe))
	routes := router.New(router.NewHosted("openrouter", up.URL+"/api/v1", router.WireOpenAICompatible, "openrouter"))
	routes.UseCredentials(func(context.Context, string, string, string) (map[string]string, error) { return nil, nil })
	ceilings, err := inference.OpenCeilings(filepath.Join(t.TempDir(), "counts.json"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &hostedServed{ceilings: ceilings, posts: func() int {
		authMu.Lock()
		defer authMu.Unlock()
		return len(*auth)
	}}
	var recMu sync.Mutex
	var records []inference.Record
	recorded := make(chan struct{}, 16)
	p, err := inference.New(inference.Config{ChatLogicalOwner: "fixture-owner", Router: routes, Ceilings: ceilings,
		Decide: func(_ context.Context, s inference.Subject, action, resource string) (string, error) {
			if granted && strings.EqualFold(s.Program, program) && action == inference.ActionComplete && resource == "host:openrouter" {
				return "permitted", nil
			}
			return "not_granted", nil
		},
		Apply: func(_ context.Context, _ inference.Subject, consumer, _, _ string) (map[string]string, string) {
			h.mu.Lock()
			h.consumers = append(h.consumers, consumer)
			h.mu.Unlock()
			return map[string]string{"Authorization": "Bearer " + secret}, "applied"
		},
		Record: func(rec inference.Record) {
			recMu.Lock()
			records = append(records, rec)
			recMu.Unlock()
			select {
			case recorded <- struct{}{}:
			default:
			}
		}})
	if err != nil {
		t.Fatal(err)
	}
	endpoint := endpointFor(t)
	host, err := ListenForPlacement(endpoint, p, placement)
	if err != nil {
		p.Close()
		t.Fatal(err)
	}
	host.ApplicationChatV3 = true
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- host.Serve(ctx) }()
	t.Cleanup(func() { stop(); <-done; p.Close() })
	h.transport = listen.FrameClient{Endpoint: endpoint, Server: fixtureServer(endpoint)}.WithDefaults(listen.DefaultFrameTimeout, MaxFrameBytes)
	h.served = &served{client: wire.NewChatClient(h.transport), endpoint: endpoint, host: host, program: program, recorded: recorded, records: func() []inference.Record {
		recMu.Lock()
		defer recMu.Unlock()
		return append([]inference.Record(nil), records...)
	}}
	return h
}

// versionStart is one chat version's Start of the fixture's hosted request,
// as its outcome and reason words, and the operation it names.
type versionStart struct {
	version         int
	outcome, reason string
	operation       string
	observeToTheEnd func(t *testing.T)
}

// startEveryVersion starts the same hosted request on chat@1, chat@3 and
// chat@4, each under its own key.
func (h *hostedServed) startEveryVersion(t *testing.T) []versionStart {
	t.Helper()
	legacy := request()
	v1, err := h.client.Start(legacy)
	if err != nil {
		t.Fatalf("chat@1 Start: %v", err)
	}
	starts := []versionStart{{version: 1, outcome: v1.Outcome.String(), reason: v1.Reason, operation: v1.Operation, observeToTheEnd: func(t *testing.T) {
		for cursor, ended := int64(0), false; !ended; {
			page, err := h.client.Observe(v1.Operation, cursor, 256, 65536, 2000)
			if err != nil || page.Outcome != wire.PageOutcomePage {
				t.Fatalf("chat@1 observe %+v %v", page, err)
			}
			cursor, ended = page.Next, page.AtEnd
		}
	}}}
	v3 := wire.NewChatV3Client(h.transport)
	window, err := v3.GetHistoryWindow()
	if err != nil || window.Window == nil {
		t.Fatalf("history window: %+v %v", window, err)
	}
	observe := func(request string) func(*testing.T) {
		return func(t *testing.T) {
			for cursor, ended := int64(0), false; !ended; {
				page, err := v3.Observe(request, cursor, 256, 65536, 2000)
				if err != nil || page.Outcome != wire.PageOutcomePage {
					t.Fatalf("chat@3 observe %+v %v", page, err)
				}
				cursor = page.Next
				for _, event := range page.Events {
					ended = ended || event.End != nil
				}
			}
		}
	}
	messages := []wire.ChatMessage{{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: legacy.Messages[0].Parts[0].Text}}}}
	guarantees := []wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}
	a3, err := v3.Start(wire.RequestV3{Identity: acceptance.RequestIdentity{Key: "every-version-3", HistoryEpoch: window.Window.HistoryEpoch},
		Target:  wire.ChatTarget{Model: legacy.Model},
		Content: wire.ChatContent{Messages: messages, Guarantees: guarantees, Credential: legacy.Credential}})
	if err != nil {
		t.Fatalf("chat@3 Start: %v", err)
	}
	starts = append(starts, versionStart{version: 3, outcome: a3.Outcome.String(), reason: a3.Reason, operation: a3.Request, observeToTheEnd: observe(a3.Request)})
	a4, err := wire.NewChatV4Client(h.transport).Start(wire.RequestV4{Identity: acceptance.RequestIdentity{Key: "every-version-4", HistoryEpoch: window.Window.HistoryEpoch},
		Target:  wire.ChatTarget{Model: legacy.Model},
		Content: wire.ChatContentV4{Messages: messages, Guarantees: guarantees, Credential: legacy.Credential}})
	if err != nil {
		t.Fatalf("chat@4 Start: %v", err)
	}
	return append(starts, versionStart{version: 4, outcome: a4.Outcome.String(), reason: a4.Reason, operation: a4.Request, observeToTheEnd: observe(a4.Request)})
}

// A caller without the complete right on the hosted server gets the same
// refusal on chat@1, chat@3 and chat@4 at the hosted endpoint, and the
// server receives nothing.
func TestHostedChatRefusesACallerWithoutHostedRightsOnEveryVersion(t *testing.T) {
	h := hostedServe(t, inference.ExecutionRemote, false)
	starts := h.startEveryVersion(t)
	for _, start := range starts {
		if start.outcome != "not_permitted" || start.reason != starts[0].reason || !strings.HasPrefix(start.reason, "rights:not_granted") {
			t.Fatalf("chat@%d: %s %q, want chat@1's not_permitted %q", start.version, start.outcome, start.reason, starts[0].reason)
		}
	}
	if posts := h.posts(); posts != 0 {
		t.Fatalf("the hosted server received %d requests", posts)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.consumers) != 0 {
		t.Fatalf("a refused caller's credential was applied: %v", h.consumers)
	}
}

// One call on each chat version at the hosted endpoint writes one audit record
// and one spending record with the same fields, records the version that ran,
// and applies the credential under chat@1's consumer.
func TestHostedChatWritesOneAuditAndSpendRecordOnEveryVersion(t *testing.T) {
	h := hostedServe(t, inference.ExecutionRemote, true)
	starts := h.startEveryVersion(t)
	for _, start := range starts {
		if start.outcome != "accepted" {
			t.Fatalf("chat@%d: %s %q", start.version, start.outcome, start.reason)
		}
		start.observeToTheEnd(t)
	}
	records := h.waitRecords(t, len(starts))
	if len(records) != len(starts) {
		t.Fatalf("%d calls wrote %d records: %+v", len(starts), len(records), records)
	}
	byOperation := map[string]inference.Record{}
	for _, rec := range records {
		byOperation[rec.Operation] = rec
	}
	first := byOperation[starts[0].operation]
	want := map[int]int{1: 0, 3: 3, 4: 4}
	for _, start := range starts {
		rec, ok := byOperation[start.operation]
		if !ok {
			t.Fatalf("chat@%d wrote no record of its own: %+v", start.version, records)
		}
		if rec.ChatVersion != want[start.version] {
			t.Fatalf("chat@%d recorded ChatVersion %d", start.version, rec.ChatVersion)
		}
		if rec.Outcome != "completed" || rec.Reason != first.Reason || rec.Host != first.Host || rec.Model != first.Model ||
			rec.Credential != first.Credential || rec.Placement != first.Placement || rec.TokensIn != first.TokensIn || rec.TokensOut != first.TokensOut ||
			!strings.EqualFold(rec.Program, h.program) || rec.Account != first.Account {
			t.Fatalf("chat@%d record %+v differs from chat@1's %+v", start.version, rec, first)
		}
	}
	if _, tokens, _, requests, _, _, _ := h.ceilings.SpendUnits("openrouter"); requests != 3 || tokens != 3*(first.TokensIn+first.TokensOut) {
		t.Fatalf("spending: %d requests and %d tokens for 3 calls of %d tokens", requests, tokens, first.TokensIn+first.TokensOut)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.consumers) != 3 || h.consumers[0] != inference.Contract || h.consumers[1] != inference.Contract || h.consumers[2] != inference.Contract {
		t.Fatalf("credential consumers %v, want chat@1's for every version", h.consumers)
	}
}

// The ordinary endpoint never sends a request to a hosted server, on chat@1,
// chat@3 or chat@4, even when the request allows hosted servers.
func TestOrdinaryEndpointChatV3NeverReachesAHostedServer(t *testing.T) {
	h := hostedServe(t, inference.ExecutionLocal, true)
	for _, start := range h.startEveryVersion(t) {
		if start.outcome != "no_host" {
			t.Fatalf("chat@%d on the ordinary endpoint: %s %q, want no_host", start.version, start.outcome, start.reason)
		}
	}
	if posts := h.posts(); posts != 0 {
		t.Fatalf("the hosted server received %d requests through the ordinary endpoint", posts)
	}
}
