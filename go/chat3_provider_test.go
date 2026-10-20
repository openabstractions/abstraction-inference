package inference

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	router "github.com/openabstractions/abstraction-router/go"
)

func TestChat3AnthropicPreservesCacheMarkersAtTheProvider(t *testing.T) {
	const oneHour = `{"type":"ephemeral","ttl":"1h"}`
	const fiveMinutes = `{"type":"ephemeral"}`
	f := setup(t, router.WireAnthropicMessages, nil)
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
	request := chat3HostedRequest(t, client)
	request.Content.Credential = "anthropic"
	request.Content.Messages = []wire.ChatMessage{
		{Role: wire.RoleSystem, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "system prefix"}}},
		{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "prior answer"}},
			Reasoning: []wire.ChatReplay{{Seal: wire.ReasoningSeal{Origin: router.WireAnthropicMessages,
				Bytes: []byte(`{"type":"thinking","thinking":"prior private trace","signature":"fixture"}`)}}}},
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "hi"}}},
	}
	request.Content.Tools = []wire.ChatTool{{Name: "lookup", Parameters: `{"type":"object"}`}}
	request.Content.Extensions = map[string]string{
		anthropicCacheExtension: `{"messages":{"0":{"0":` + oneHour + `},"1":{"0":` + fiveMinutes + `},"2":{"0":` + fiveMinutes + `}},"tools":{"0":` + oneHour + `}}`,
	}
	request.Content.RequiredExtensions = []string{anthropicCacheExtension}
	start, err := client.Start(request)
	if err != nil || start.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("admission %+v %v", start, err)
	}
	select {
	case <-f.provider.visible(caller, start.Request).finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	posts := f.up.posts()
	if len(posts) != 1 {
		t.Fatalf("expected one Anthropic request, got %d", len(posts))
	}
	type block struct {
		Type  string
		Text  string
		Cache json.RawMessage `json:"cache_control"`
	}
	var body struct {
		System   []block
		Messages []struct{ Content []block }
		Tools    []block
	}
	if err := json.Unmarshal([]byte(posts[0].body), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.System) != 1 || string(body.System[0].Cache) != oneHour || len(body.Tools) != 1 || string(body.Tools[0].Cache) != oneHour ||
		len(body.Messages) != 2 || len(body.Messages[0].Content) != 2 || len(body.Messages[1].Content) != 1 {
		t.Fatalf("cache projections: %+v", body)
	}
	prior, reply := body.Messages[0].Content[0], body.Messages[0].Content[1]
	if prior.Type != "thinking" || prior.Cache != nil || reply.Text != "prior answer" || string(reply.Cache) != fiveMinutes ||
		string(body.Messages[1].Content[0].Cache) != fiveMinutes {
		t.Fatalf("cache markers moved to the wrong block: %+v", body)
	}
}

func TestChat3ProgramAccountingKeepsCredentialAndProvenSubjectTotals(t *testing.T) {
	now := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "counts.json")
	c, err := OpenCeilings(path, nil, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	a, b := caller, caller
	b.Program = "another-program"
	if err := c.SetProgramLimit("credential", a, Ceiling{RequestsPerDay: 1}); err != nil {
		t.Fatal(err)
	}
	if err := c.AddForSubject("credential", a, 7, 3, 12); err != nil {
		t.Fatal(err)
	}
	if unit, over := c.ExceededProgram("credential", a); !over || unit != "requests" {
		t.Fatalf("limit %s %v", unit, over)
	}
	if _, over := c.ExceededProgram("credential", b); over {
		t.Fatal("one program consumed another's limit")
	}
	if err := c.AddForSubject("credential", b, 2, 4, 5); err != nil {
		t.Fatal(err)
	}
	_, tokens, micros, requests, _, _, _ := c.SpendUnits("credential")
	if tokens != 16 || micros != 17 || requests != 2 {
		t.Fatalf("credential totals %d %d %d", tokens, micros, requests)
	}
	_, tokens, micros, requests = c.ProgramSpend("credential", a)
	if tokens != 10 || micros != 12 || requests != 1 {
		t.Fatalf("program totals %d %d %d", tokens, micros, requests)
	}
	reopened, err := OpenCeilings(path, nil, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	_, tokens, _, requests = reopened.ProgramSpend("credential", a)
	if tokens != 10 || requests != 1 {
		t.Fatal("program counters lost across reopen")
	}
	_, tokens, _, _ = reopened.ProgramSpend("different-credential", a)
	if tokens != 0 {
		t.Fatal("program subtotal crossed credentials")
	}
	now = now.Add(24 * time.Hour)
	_, tokens, _, requests = reopened.ProgramSpend("credential", a)
	if tokens != 0 || requests != 0 {
		t.Fatal("program counters did not roll over with credential day")
	}
	if err := reopened.AddForSubject("credential", a, math.MaxInt64, math.MaxInt64, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if err := reopened.AddForSubject("credential", a, 1, 1, 1); err != nil {
		t.Fatal(err)
	}
	_, tokens, micros, _ = reopened.ProgramSpend("credential", a)
	if tokens != math.MaxInt64 || micros != math.MaxInt64 {
		t.Fatal("observed counters overflowed")
	}
}

func TestChat3UnboundOwnerRefusesBeforeAdmissionAndBindsOnce(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, func(config *Config) { config.ChatLogicalOwner = "" })
	posts, uses := len(f.up.posts()), f.applier.count()
	if window := f.provider.GetChatHistoryWindow(caller); window.Outcome != wire.ChatHistoryOutcomeUnavailable || window.Window != nil {
		t.Fatalf("unbound history %+v", window)
	}
	r := chat3RequestFixture()
	r.Identity.HistoryEpoch = f.provider.chat3History.window().HistoryEpoch
	r.Target.Model, r.Content.Credential = "anthropic/claude-sonnet-5", "openrouter"
	r.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}
	if a := f.provider.StartV3(context.Background(), caller, r); a.Outcome != wire.ChatStartOutcomeUnavailable || a.Reason != "history:owner_unbound" {
		t.Fatalf("unbound start %+v", a)
	}
	if len(f.provider.chat3History.open.entries) != 0 || len(f.up.posts()) != posts || f.applier.count() != uses {
		t.Fatal("unbound chat3 produced an admission or effect")
	}
	if err := f.provider.BindChatV3LogicalOwner(""); err == nil {
		t.Fatal("blank logical owner bound")
	}
	if err := f.provider.BindChatV3LogicalOwner("persistent-job-owner"); err != nil {
		t.Fatal(err)
	}
	if err := f.provider.BindChatV3LogicalOwner("persistent-job-owner"); err != nil {
		t.Fatal(err)
	}
	if err := f.provider.BindChatV3LogicalOwner("replacement-owner"); err == nil {
		t.Fatal("logical owner changed")
	}
	window := f.provider.GetChatHistoryWindow(caller)
	if window.Window == nil || window.Window.LogicalOwner != "persistent-job-owner" || window.Window.HistoryEpoch != r.Identity.HistoryEpoch {
		t.Fatalf("bound window %+v", window)
	}
	if a := f.provider.StartV3(context.Background(), caller, r); a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("bound start %+v", a)
	}
	if err := f.provider.BindChatV3LogicalOwner("replacement-owner"); err == nil {
		t.Fatal("accepted history changed owner")
	}
}

func TestChat3UnboundOwnerLeavesLegacyAdmissionUnchanged(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, func(config *Config) { config.ChatLogicalOwner = "" })
	a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("legacy admission %+v", a)
	}
	_, reply, _ := drain(t, f.provider, caller, a.Operation)
	if reply.Outcome != wire.ReplyOutcomeCompleted || len(f.up.posts()) != 1 {
		t.Fatalf("legacy completion %+v", reply)
	}
}

func TestChat3ProgramBudgetRefusesBeforeCredentialAndUpstream(t *testing.T) {
	c, err := OpenCeilings(filepath.Join(t.TempDir(), "counts.json"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SetProgramLimit("openrouter", caller, Ceiling{RequestsPerDay: 1}); err != nil {
		t.Fatal(err)
	}
	f := setup(t, router.WireOpenAICompatible, func(config *Config) { config.Ceilings = c })
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	r := chat3HostedRequest(t, client)
	a, err := client.Start(r)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("first admission %+v %v", a, err)
	}
	f.waitLogged(t, 1)
	posts, uses := len(f.up.posts()), f.applier.count()
	r.Identity.Key += "-next"
	a, err = client.Start(r)
	if err != nil || a.Outcome != wire.ChatStartOutcomeBudgetExceeded || a.Reason != "budget:requests:"+caller.Program {
		t.Fatalf("budget admission %+v %v", a, err)
	}
	if len(f.up.posts()) != posts || f.applier.count() != uses {
		t.Fatal("spent program budget applied credential or sent upstream")
	}
}

// The fixture's subject stands for the receiving boundary's attested subject.
// Real client frames and dispatcher codecs surround the real provider/HTTP path.
type chat3BoundFixture struct {
	p       *Provider
	subject Subject
	ctx     context.Context
}

func (f chat3BoundFixture) GetHistoryWindow() (wire.ChatHistoryRead, error) {
	return f.p.GetChatHistoryWindow(f.subject), nil
}
func (f chat3BoundFixture) Start(r wire.RequestV3) (wire.ChatAdmission, error) {
	return f.p.StartV3(f.ctx, f.subject, r), nil
}
func (f chat3BoundFixture) Observe(id string, c, n, b, w int64) (wire.ChatPage, error) {
	return f.p.ObserveV3(f.ctx, f.subject, id, c, n, b, w), nil
}
func (f chat3BoundFixture) Cancel(id string) (wire.ChatCancellation, error) {
	return f.p.CancelV3(context.Background(), f.subject, id), nil
}

// chat4BoundFixture serves chat@4 on the same provider.
type chat4BoundFixture struct{ chat3BoundFixture }

func (f chat4BoundFixture) Start(r wire.RequestV4) (wire.ChatAdmission, error) {
	return f.p.StartV4(f.ctx, f.subject, r), nil
}

// chat4Client is a generated chat@4 client over the provider for subject.
func chat4Client(t *testing.T, p *Provider, subject Subject) *wire.ChatV4Client {
	return wire.NewChatV4Client(&wire.ChatV4Dispatcher{Handler: chat4BoundFixture{chat3BoundFixture{p, subject, t.Context()}}})
}

// chat4HostedRequest is chat3HostedRequest as chat@4 spells it.
func chat4HostedRequest(t *testing.T, client *wire.ChatV4Client) wire.RequestV4 {
	t.Helper()
	window, err := client.GetHistoryWindow()
	if err != nil || window.Window == nil {
		t.Fatalf("history: %+v %v", window, err)
	}
	r := chatversion.Up(chat3RequestFixture())
	r.Identity.HistoryEpoch = window.Window.HistoryEpoch
	r.Target.Model = "anthropic/claude-sonnet-5"
	r.Content.Credential = "openrouter"
	r.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}
	return r
}

func chat3HostedRequest(t *testing.T, client *wire.ChatV3Client) wire.RequestV3 {
	t.Helper()
	window, err := client.GetHistoryWindow()
	if err != nil || window.Window == nil {
		t.Fatalf("history: %+v %v", window, err)
	}
	r := chat3RequestFixture()
	r.Identity.HistoryEpoch = window.Window.HistoryEpoch
	r.Target.Model = "anthropic/claude-sonnet-5"
	r.Content.Credential = "openrouter"
	r.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}
	return r
}

func TestChat3GeneratedClientRunsOneAdmissionThroughReasoningAndAnswer(t *testing.T) {
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	completed := make(chan struct{})
	var completedOnce sync.Once
	f := setup(t, router.WireOpenAICompatible, func(config *Config) {
		record := config.Record
		config.Record = func(rec Record) {
			// Terminal observation precedes accounting. Record completion before
			// the deliberate conflict to exercise accounting in the other order.
			if rec.ChatVersion == 3 && rec.Outcome == "conflict" {
				select {
				case <-completed:
				case <-ctx.Done():
					t.Errorf("completion accounting: %v", ctx.Err())
					return
				}
			}
			record(rec)
			if rec.ChatVersion == 3 && rec.Outcome == "completed" {
				completedOnce.Do(func() { close(completed) })
			}
		}
	})
	f.up.reasoning = []string{"thinking", " separately"}
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, ctx}})
	request := chat3HostedRequest(t, client)
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start: %+v %v", a, err)
	}
	duplicate, err := client.Start(request)
	if err != nil || duplicate.Request != a.Request {
		t.Fatalf("replay: %+v %v", duplicate, err)
	}
	conflict := request
	conflict.Content.Messages = append([]wire.ChatMessage(nil), request.Content.Messages...)
	conflict.Content.Messages[0].Parts = []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "other"}}
	if changed, err := client.Start(conflict); err != nil || changed.Outcome != wire.ChatStartOutcomeConflict {
		t.Fatalf("different body: %+v %v", changed, err)
	}
	var answer, reasoning strings.Builder
	var end *wire.ChatResult
	var cursor int64
	for steps := 0; steps < 100 && end == nil; steps++ {
		page, err := client.Observe(a.Request, cursor, 256, 65536, 1000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observe: %+v %v", page, err)
		}
		for _, event := range page.Events {
			if event.Sequence != cursor {
				t.Fatalf("sequence %d want %d", event.Sequence, cursor)
			}
			cursor++
			if event.Part != nil {
				switch event.Part.Kind {
				case wire.ChatPartKindText:
					answer.WriteString(event.Part.Text)
				case wire.ChatPartKindReasoning:
					reasoning.WriteString(event.Part.Text)
				}
			}
			if event.End != nil {
				end = event.End
			}
		}
		if page.Next != cursor {
			t.Fatalf("cursor %d want %d", page.Next, cursor)
		}
	}
	if end == nil || end.Outcome != wire.ChatResultOutcomeCompleted || answer.String() != "Hello!" || reasoning.String() != "thinking separately" {
		t.Fatalf("answer %q reasoning %q end %+v", answer.String(), reasoning.String(), end)
	}
	if end.ServedBy == nil || end.ServedBy.Place != wire.ServedPlaceHosted || end.ServedBy.Server != "openrouter" {
		t.Fatalf("serving fact %+v", end.ServedBy)
	}
	if end.Usage.Input == nil || *end.Usage.Input != 7 || end.Usage.Output == nil || *end.Usage.Output != 3 {
		t.Fatalf("usage %+v", end.Usage)
	}
	if len(f.up.posts()) != 1 {
		t.Fatalf("generated %d upstream calls", len(f.up.posts()))
	}
	foreign := caller
	foreign.Program = "other"
	if page := f.provider.ObserveV3(context.Background(), foreign, a.Request, 0, 256, 65536, 0); page.Outcome != wire.PageOutcomeUnknown {
		t.Fatal("foreign subject observed request")
	}
	if page := f.provider.Observe(context.Background(), caller, a.Request, 0, 256, 65536, 0); page.Outcome != wire.PageOutcomeUnknown {
		t.Fatal("legacy receiver observed chat3 events")
	}
	if cancel := f.provider.Cancel(context.Background(), caller, a.Request); cancel.Outcome != wire.CancelOutcomeUnknown {
		t.Fatal("legacy receiver cancelled chat3 request")
	}
	records := f.logged()
	for len(records) < 2 {
		select {
		case <-f.recorded:
		case <-ctx.Done():
			t.Fatalf("accounting: %v: %+v", ctx.Err(), f.logged())
		}
		records = f.logged()
	}
	if len(records) != 2 {
		t.Fatalf("accounting %+v", records)
	}
	var completedRecord, conflictRecord bool
	for _, rec := range records {
		if rec.ChatVersion != 3 || rec.Account != caller.Account || rec.Program != caller.Program {
			t.Fatalf("accounting subject %+v", rec)
		}
		switch rec.Outcome {
		case "completed":
			if completedRecord || rec.Operation != a.Request || rec.TokensIn != 7 || rec.TokensOut != 3 || rec.Credential != request.Content.Credential || rec.ChatUsage == nil || rec.ChatUsage.Input == nil || *rec.ChatUsage.Input != 7 || rec.ChatUsage.Output == nil || *rec.ChatUsage.Output != 3 {
				t.Fatalf("completion accounting %+v", rec)
			}
			completedRecord = true
		case "conflict":
			if conflictRecord || rec.Operation != "" || rec.Reason != "history:conflict" || rec.TokensIn != 0 || rec.TokensOut != 0 || rec.ChatUsage != nil {
				t.Fatalf("conflict accounting %+v", rec)
			}
			conflictRecord = true
		default:
			t.Fatalf("unexpected accounting %+v", rec)
		}
	}
	if !completedRecord || !conflictRecord {
		t.Fatalf("accounting %+v", records)
	}
}

func TestChat3UnsupportedRequirementRefusesBeforeUpstream(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	r := chat3HostedRequest(t, client)
	r.Content.Options = &wire.ChatOptions{ToolChoice: &wire.ChatToolChoice{Kind: wire.ChatToolChoiceKindRequired}}
	a, err := client.Start(r)
	if err != nil || a.Outcome != wire.ChatStartOutcomeUnsupported || len(f.up.posts()) != 0 {
		t.Fatalf("unsupported: %+v %v posts %d", a, err, len(f.up.posts()))
	}
}

func TestChat3SealOmissionRecordsKeepAdmittedPlacement(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	f.up.reasoning = []string{strings.Repeat("r", chat3SealBytes+1)}
	records := collectRecords(f.provider)
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	request := chat3HostedRequest(t, client)
	request.Content.Messages = append([]wire.ChatMessage{{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "previous answer"}}, Reasoning: []wire.ChatReplay{{Block: 0, Seal: wire.ReasoningSeal{Origin: router.WireAnthropicMessages, Bytes: []byte(`{"type":"thinking","signature":"s"}`)}}}}}, request.Content.Messages...)
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatal(a, err)
	}
	var cursor int64
	ended := false
	for steps := 0; steps < 100 && !ended; steps++ {
		page, err := client.Observe(a.Request, cursor, 256, 65536, 1000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatal(page.Outcome, err)
		}
		cursor = page.Next
		for _, event := range page.Events {
			if event.End != nil {
				ended = true
			}
		}
	}
	if !ended {
		t.Fatal("chat did not end")
	}
	omitted := 0
	for _, record := range records.wait(t, 3) {
		if record.Host != "openrouter" || record.Placement != wire.ServedPlaceHosted {
			t.Fatal(record)
		}
		if record.Outcome == "seal_omitted" {
			omitted++
		}
	}
	if omitted != 2 {
		t.Fatal("both replay and received-seal omissions must retain placement", omitted)
	}
}

func TestChat3HistoryRetainsRunningWorkBeyondMinimumHorizon(t *testing.T) {
	h, now, subject := chat3HistoryFixture(t)
	identity := chat3RequestFixture().Identity
	identity.HistoryEpoch = h.window().HistoryEpoch
	e, owner, _, _, _ := h.reserveHistory(subject, identity, chat3Digest{1}, now)
	if !owner {
		t.Fatal("not admission owner")
	}
	h.begin(e)
	h.complete(e, wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: "one"}, now)
	got, owner, outcome, _, _ := h.reserveHistory(subject, identity, chat3Digest{1}, now.Add(10*time.Minute))
	if owner || outcome != wire.ChatStartOutcomeAccepted || got != e {
		t.Fatal("long accepted work lost replay identity")
	}
	h.finish(e, false, now.Add(10*time.Minute))
	_, owner, outcome, _, _ = h.reserveHistory(subject, identity, chat3Digest{1}, now.Add(10*time.Minute+30*time.Second))
	if owner || outcome != wire.ChatStartOutcomeAccepted {
		t.Fatal("terminal retention missing")
	}
	_, owner, outcome, _, _ = h.reserveHistory(subject, identity, chat3Digest{1}, now.Add(11*time.Minute))
	if owner || outcome != wire.ChatStartOutcomeUnknown {
		t.Fatal("expired work admitted")
	}
}

func TestChat3WaitDeadlinePreservesAcceptedLoadingWorkAndHandle(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		cfg.WaitExecution = func(ctx context.Context, _ *router.Host, _ string) ExecutionPreparation {
			once.Do(func() { close(entered) })
			select {
			case <-release:
				return ExecutionPreparation{Ready: true}
			case <-ctx.Done():
				return ExecutionPreparation{Reason: "cancel"}
			}
		}
	})
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	r := chat3HostedRequest(t, client)
	a, err := client.Start(r)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start: %+v %v", a, err)
	}
	<-entered
	wait, stop := context.WithCancel(context.Background())
	stop()
	page := f.provider.ObserveV3(wait, caller, a.Request, 0, 256, 65536, 1000)
	if page.Next != 0 || len(page.Events) != 0 || page.AtEnd {
		t.Fatalf("ended wait changed cursor: %+v", page)
	}
	if op := f.provider.visible(caller, a.Request); op == nil || op.stopped() != "" {
		t.Fatal("wait expiry cancelled accepted work")
	}
	if duplicate, err := client.Start(r); err != nil || duplicate.Request != a.Request {
		t.Fatalf("lost handle: %+v %v", duplicate, err)
	}
	close(release)
	var cursor int64
	for i := 0; i < 100; i++ {
		page, err := client.Observe(a.Request, cursor, 256, 65536, 1000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("resume: %+v %v", page, err)
		}
		cursor = page.Next
		if page.AtEnd {
			if len(f.up.posts()) != 1 {
				t.Fatal("resumed through extra inference")
			}
			return
		}
	}
	t.Fatal("accepted operation did not complete after load")
}

func TestChat3ExplicitCancelStopsAcceptedLoadingBeforeUpstream(t *testing.T) {
	entered := make(chan struct{})
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		cfg.WaitExecution = func(ctx context.Context, _ *router.Host, _ string) ExecutionPreparation {
			close(entered)
			<-ctx.Done()
			return ExecutionPreparation{Reason: "cancel"}
		}
	})
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	r := chat3HostedRequest(t, client)
	a, err := client.Start(r)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start: %+v %v", a, err)
	}
	<-entered
	cancel, err := client.Cancel(a.Request)
	if err != nil || cancel.Outcome != wire.CancelOutcomeCancelled || cancel.ResultOutcome == nil || *cancel.ResultOutcome != wire.ChatResultOutcomeCancelled {
		t.Fatalf("cancel: %+v %v", cancel, err)
	}
	page, err := client.Observe(a.Request, 0, 256, 65536, 0)
	if err != nil || !page.AtEnd || len(page.Events) != 1 || page.Events[0].End == nil || page.Events[0].End.Outcome != wire.ChatResultOutcomeCancelled {
		t.Fatalf("terminal: %+v %v", page, err)
	}
	if len(f.up.posts()) != 0 {
		t.Fatal("cancelled load sent upstream")
	}
}

// JOB-A16: a preaccept authority refusal consumes no identity. The same
// persisted key may be enforced again after an explicit permission answer.
func TestChat3PreacceptAuthorityRefusalDoesNotConsumeIdentity(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	r := chat3HostedRequest(t, client)
	f.policy.mu.Lock()
	f.policy.rules[caller.Program+" "+ActionComplete+" host:openrouter"] = "not_granted"
	f.policy.mu.Unlock()
	denied, err := client.Start(r)
	if err != nil || denied.Outcome != wire.ChatStartOutcomeNotPermitted || denied.Refusal == nil || len(f.up.posts()) != 0 {
		t.Fatalf("denial: %+v %v", denied, err)
	}
	if len(f.provider.chat3History.open.entries) != 0 {
		t.Fatal("authority preflight consumed identity")
	}
	f.policy.mu.Lock()
	f.policy.rules[caller.Program+" "+ActionComplete+" host:openrouter"] = "permitted"
	f.policy.mu.Unlock()
	allowed, err := client.Start(r)
	if err != nil || allowed.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("same identity after answer: %+v %v", allowed, err)
	}
	f.policy.mu.Lock()
	asked := len(f.policy.asked)
	f.policy.rules[caller.Program+" "+ActionComplete+" host:openrouter"] = "not_granted"
	f.policy.mu.Unlock()
	replayed, err := client.Start(r)
	if err != nil || replayed.Request != allowed.Request {
		t.Fatalf("accepted identity changed: %+v %v", replayed, err)
	}
	f.policy.mu.Lock()
	after := len(f.policy.asked)
	f.policy.mu.Unlock()
	if after != asked {
		t.Fatal("accepted duplicate repeated authority preflight")
	}
}

// startTag names the Start an authority question came from.
type startTag struct{}

// A hosted chat@3 Start holds its key before it asks anything. A second Start
// of the same key waits for the first and asks nothing: one upstream call, and
// both callers get the same request. When the first is refused, or its caller
// leaves, the waiting Start gets that answer and the key is free for the next
// Start.
func TestChat3ConcurrentPreflightsCommitOneAcceptedOperation(t *testing.T) {
	for _, c := range []struct {
		name, answer string
		leaves       bool
	}{
		{"accepted", "permitted", false},
		{"refused", "not_granted", false},
		{"caller leaves", "", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			arrived, release := make(chan struct{}, 1), make(chan struct{})
			var mu sync.Mutex
			asked := map[string]int{}
			askedBy := func(tag string) int {
				mu.Lock()
				defer mu.Unlock()
				return asked[tag]
			}
			f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
				cfg.Decide = func(ctx context.Context, _ Subject, _, _ string) (string, error) {
					tag, _ := ctx.Value(startTag{}).(string)
					mu.Lock()
					asked[tag]++
					n := asked[tag]
					mu.Unlock()
					if tag != "first" || n > 1 {
						return "permitted", nil
					}
					arrived <- struct{}{}
					select {
					case <-release:
						return c.answer, nil
					case <-ctx.Done():
						return "", ctx.Err()
					}
				}
			})
			client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
			r := chat3HostedRequest(t, client)
			firstCtx, leave := context.WithCancel(context.WithValue(context.Background(), startTag{}, "first"))
			defer leave()
			first, second := make(chan wire.ChatAdmission, 1), make(chan wire.ChatAdmission, 1)
			go func() { first <- f.provider.StartV3(firstCtx, caller, r) }()
			<-arrived
			go func() {
				second <- f.provider.StartV3(context.WithValue(context.Background(), startTag{}, "second"), caller, r)
			}()
			// The second Start waits on the first's key: at the history
			// lookup, or at the reservation when it came before the commit.
			waitForGoroutineIn(t, "(*Provider).startV4", "(*Provider).reserveChat3")
			if c.leaves {
				leave()
			} else {
				close(release)
			}
			a, b := <-first, <-second
			if n := askedBy("second"); n != 0 || askedBy("") != 0 {
				t.Fatalf("the waiting Start asked %d questions, and %d came from no Start", n, askedBy(""))
			}
			if c.answer == "permitted" {
				if a.Outcome != wire.ChatStartOutcomeAccepted || b.Outcome != wire.ChatStartOutcomeAccepted || a.Request != b.Request {
					t.Fatalf("admissions: %+v %+v", a, b)
				}
				<-f.provider.visible(caller, a.Request).finished
				if len(f.up.posts()) != 1 {
					t.Fatalf("one key sent %d upstream calls", len(f.up.posts()))
				}
				return
			}
			if a.Outcome == wire.ChatStartOutcomeAccepted || b.Outcome != a.Outcome || b.Reason != a.Reason || b.Request != "" {
				t.Fatalf("the waiting Start answered %+v for %+v", b, a)
			}
			if len(f.up.posts()) != 0 {
				t.Fatal("a refused key reached the host")
			}
			// The key is free: the next Start of it asks and is accepted.
			if next := f.provider.StartV3(context.WithValue(context.Background(), startTag{}, "next"), caller, r); next.Outcome != wire.ChatStartOutcomeAccepted || askedBy("next") == 0 {
				t.Fatalf("the next Start: %+v after %d questions", next, askedBy("next"))
			} else {
				<-f.provider.visible(caller, next.Request).finished
			}
		})
	}
}

// waitForGoroutineIn waits until a goroutine is blocked in a select of its
// own in one of the functions named fns.
func waitForGoroutineIn(t *testing.T, fns ...string) {
	t.Helper()
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			buf = make([]byte, 2*len(buf))
			continue
		}
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			lines := strings.SplitN(g, "\n", 3)
			if len(lines) < 2 || !strings.Contains(lines[0], " [select") {
				continue
			}
			for _, fn := range fns {
				if strings.Contains(lines[1], "."+fn+"(") {
					return
				}
			}
		}
		runtime.Gosched()
	}
}

func TestChat3PolicyLocalOnlyRefusesHostedCandidateBeforeEveryEffect(t *testing.T) {
	cloud := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("hosted survey or dispatch") }))
	defer cloud.Close()
	local := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("privacy refusal fell back to local") }))
	defer local.Close()
	routes := router.New(router.NewHosted("cloud", cloud.URL, router.WireOpenAICompatible, "cloudcred"), router.OpenAICompatible("local", local.URL, "/v1", []string{"local-model"}))
	routes.UseCredentials(func(context.Context, string, string, string) (map[string]string, error) {
		t.Error("survey credential")
		return nil, nil
	})
	p, err := New(Config{ChatLogicalOwner: "fixture-job-owner", Router: routes, ResolveSelectionV2: selectionPolicy, Decide: func(context.Context, Subject, string, string) (string, error) {
		t.Error("authority admission")
		return "permitted", nil
	}, Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
		t.Error("credential application")
		return nil, "applied"
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	r := chat3RequestFixture()
	r.Identity.HistoryEpoch = p.chat3History.window().HistoryEpoch
	r.Target = wire.ChatTarget{SelectionPolicy: "offline"}
	r.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeLocalOnly}
	a := p.StartV3(context.Background(), caller, r)
	if a.Outcome != wire.ChatStartOutcomeNoHost || a.Reason != "selection:placement" || a.Request != "" {
		t.Fatalf("privacy refusal %+v", a)
	}
}

func TestChat3PolicyLocalOnlyRejectsConflictsAndDuplicateRestrictions(t *testing.T) {
	p, err := New(Config{ChatLogicalOwner: "fixture-job-owner", Router: router.New(), ResolveSelectionV2: selectionPolicy, Decide: func(context.Context, Subject, string, string) (string, error) {
		t.Error("authority admission")
		return "permitted", nil
	}, Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
		t.Error("credential application")
		return nil, "applied"
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for _, tc := range []struct {
		guarantees []wire.ChatGuarantee
		credential string
		remote     bool
	}{
		{[]wire.ChatGuarantee{wire.ChatGuaranteeLocalOnly, wire.ChatGuaranteeLocalOnly}, "", false},
		{[]wire.ChatGuarantee{wire.ChatGuaranteeHostedAllowed}, "", false},
		{[]wire.ChatGuarantee{wire.ChatGuaranteeNoRetention}, "", false},
		{[]wire.ChatGuarantee{wire.ChatGuaranteeLocalOnly}, "credential", false},
		{[]wire.ChatGuarantee{wire.ChatGuaranteeLocalOnly}, "", true},
	} {
		r := chat3RequestFixture()
		r.Identity.HistoryEpoch = p.chat3History.window().HistoryEpoch
		r.Target = wire.ChatTarget{SelectionPolicy: "offline"}
		r.Content.Guarantees = tc.guarantees
		r.Content.Credential = tc.credential
		ctx := context.Background()
		if tc.remote {
			ctx = WithExecutionPlacement(ctx, ExecutionRemote)
		}
		if a := p.StartV3(ctx, caller, r); a.Outcome != wire.ChatStartOutcomeInvalid || a.Request != "" {
			t.Fatalf("conflict %+v: %+v", tc, a)
		}
	}
}

func TestChat3PolicyLocalOnlyRunsAnAllowedLocalPolicy(t *testing.T) {
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/tags":
			fmt.Fprint(w, `{"models":[{"name":"local-model"}]}`)
		case "/api/ps":
			fmt.Fprint(w, `{"models":[]}`)
		case "/api/show":
			fmt.Fprint(w, `{"capabilities":["completion"]}`)
		case "/v1/chat/completions":
			posts.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"local\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	p, err := New(Config{ChatLogicalOwner: "fixture-job-owner", Router: router.New(router.Ollama(server.URL)), LocalHTTP: fixtureEngineHTTP(server.Client()), ResolveSelectionV2: func(context.Context, Subject, string) (wire.SelectionPolicyV2, bool, error) {
		return wire.SelectionPolicyV2{Name: "offline", Candidates: []wire.SelectionCandidateV2{{Model: "local-model", Placement: wire.CandidatePlacementLocal}}}, true, nil
	}, Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil }, Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
		t.Error("local credential")
		return nil, "applied"
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	r := chat3RequestFixture()
	r.Identity.HistoryEpoch = p.chat3History.window().HistoryEpoch
	r.Target = wire.ChatTarget{SelectionPolicy: "offline"}
	r.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeLocalOnly}
	a := p.StartV3(context.Background(), caller, r)
	if a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("local admission %+v", a)
	}
	<-p.visible(caller, a.Request).finished
	if posts.Load() != 1 {
		t.Fatalf("local posts %d", posts.Load())
	}
}

func TestChat3OriginKeepsQuietStreamUntilItsTerminalEvent(t *testing.T) {
	var mu sync.Mutex
	clock := time.Now()
	readClock := make(chan struct{}, 2)
	var advanced bool
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		if advanced {
			select {
			case readClock <- struct{}{}:
			default:
			}
		}
		return clock
	}
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) { cfg.Now = now; cfg.Idle = time.Hour })
	f.up.release = make(chan struct{})
	f.up.chunks = []string{"first", "after the quiet interval"}
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
	a, err := client.Start(chat3HostedRequest(t, client))
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start %+v %v", a, err)
	}
	page, err := client.Observe(a.Request, 0, 256, 65536, 1000)
	if err != nil || len(page.Events) == 0 {
		t.Fatalf("first token %+v %v", page, err)
	}
	mu.Lock()
	clock = clock.Add(180 * time.Second)
	advanced = true
	mu.Unlock()
	// The watch sleeps until its next deadline; wake it to decide the quiet
	// stream at the advanced clock.
	f.provider.wakeWatch()
	op := f.provider.visible(caller, a.Request)
	for range cap(readClock) {
		select {
		case <-readClock:
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
	select {
	case <-op.finished:
		t.Fatal("quiet provider stream ended before its terminal event")
	default:
	}
	close(f.up.release)
	select {
	case <-op.finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	page, err = client.Observe(a.Request, page.Next, 256, 65536, 0)
	if err != nil || !page.AtEnd {
		t.Fatalf("terminal %+v %v", page, err)
	}
	end := page.Events[len(page.Events)-1].End
	if end == nil || end.Outcome != wire.ChatResultOutcomeCompleted || len(f.up.posts()) != 1 {
		t.Fatalf("origin terminal %+v posts %d", end, len(f.up.posts()))
	}
}

func TestChat3OriginReportsActualLoadPhaseBeginningsWithoutCounts(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		cfg.WaitExecution = func(ctx context.Context, _ *router.Host, _ string) ExecutionPreparation {
			for _, phase := range []string{"metadata", "tensors", "context", "graph"} {
				ReportExecutionProgress(ctx, phase)
			}
			return ExecutionPreparation{Ready: true}
		}
	})
	f.up.reasoning = []string{"thinking"}
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	a, err := client.Start(chat3HostedRequest(t, client))
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start %+v %v", a, err)
	}
	<-f.provider.visible(caller, a.Request).finished
	page, err := client.Observe(a.Request, 0, 256, 65536, 0)
	if err != nil || !page.AtEnd {
		t.Fatalf("events %+v %v", page, err)
	}
	var phases []string
	for _, event := range page.Events {
		if p := event.Progress; p != nil {
			phases = append(phases, string(p.Phase))
			if p.Done != nil || p.Total != nil || p.Unit != "" {
				t.Fatal("begun phase fabricated completed work")
			}
		}
	}
	if strings.Join(phases, ",") != "metadata,tensors,context,graph" || len(f.up.posts()) != 1 {
		t.Fatalf("phases %v posts %d", phases, len(f.up.posts()))
	}
}

// A fixture holder delays its yield: a chat@3 observer reads a queued
// progress record naming the card wait, then a queued record without it
// once the grant lands (ruling 2026-12-05 u-4; ChatProgress.waiting).
func TestChat3ObserverReadsTheCardWaitWordUntilTheGrant(t *testing.T) {
	const word = "card:held_by:another-app"
	yielded := make(chan struct{})
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		cfg.WaitExecution = func(ctx context.Context, _ *router.Host, _ string) ExecutionPreparation {
			ReportExecutionWaiting(ctx, word)
			ReportExecutionWaiting(ctx, word)
			select {
			case <-yielded:
			case <-ctx.Done():
				return ExecutionPreparation{Reason: "canceled"}
			}
			ReportExecutionWaiting(ctx, "")
			return ExecutionPreparation{Ready: true}
		}
	})
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	a, err := client.Start(chat3HostedRequest(t, client))
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start %+v %v", a, err)
	}
	waiting, err := client.Observe(a.Request, 0, 256, 65536, 20000)
	if err != nil || len(waiting.Events) != 1 || waiting.Events[0].Progress == nil ||
		waiting.Events[0].Progress.Phase != wire.ChatProgressPhaseQueued || waiting.Events[0].Progress.Waiting != word {
		t.Fatalf("the observer did not read the wait word: %+v %v", waiting, err)
	}
	close(yielded)
	<-f.provider.visible(caller, a.Request).finished
	page, err := client.Observe(a.Request, waiting.Next, 256, 65536, 0)
	if err != nil || !page.AtEnd || len(page.Events) == 0 {
		t.Fatalf("events %+v %v", page, err)
	}
	cleared := page.Events[0].Progress
	if cleared == nil || cleared.Phase != wire.ChatProgressPhaseQueued || cleared.Waiting != "" {
		t.Fatalf("the grant did not clear the word: %+v", page.Events[0])
	}
	for _, event := range page.Events[1:] {
		if event.Progress != nil && event.Progress.Waiting != "" {
			t.Fatalf("the word came back after the grant: %+v", event)
		}
	}
}
