package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// The catalogue-MTP short reply (research/live-runs/2026-10-03-catalogue-mtp.md):
// a model server spends the whole output budget in reasoning_content. The
// reply is a typed refusal, never a silent empty completion, and the trace
// never becomes answer text (INF-Q8).
func TestAReasoningOnlyReplyIsATypedRefusalNotEmptyText(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	f.up.chunks = nil
	f.up.reasoning = []string{"Let me think", " about hello."}
	f.up.input, f.up.output = 22, 128
	a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	text, reply, deltas := drain(t, f.provider, caller, a.Operation)
	if text != "" || reply.Outcome != wire.ReplyOutcomeRefused || reply.Reason != ReasonReasoningOnly {
		t.Fatalf("text %q reply %+v", text, reply)
	}
	if reply.Usage.Output != 128 {
		t.Fatalf("usage lost: %+v", reply.Usage)
	}
	for _, d := range deltas {
		if d.Part != nil && strings.Contains(d.Part.Text, "think") {
			t.Fatalf("reasoning delivered as a part: %+v", d)
		}
	}
}

// Reasoning followed by visible text completes with the text alone.
func TestReasoningBeforeTextKeepsOnlyTheText(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	f.up.chunks = []string{"Hello."}
	f.up.reasoning = []string{"Greeting requested."}
	a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
	text, reply, _ := drain(t, f.provider, caller, a.Operation)
	if text != "Hello." || reply.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("text %q reply %+v", text, reply)
	}
}

// A thinking-only reply on the Anthropic wire ends refused with
// upstream:reasoning_only, as on the OpenAI-compatible wire (INF-Q8), and its
// thinking never becomes a text part.
func TestAnAnthropicThinkingOnlyReplyIsATypedRefusal(t *testing.T) {
	f := setup(t, router.WireAnthropicMessages, nil)
	f.up.chunks = nil
	f.up.reasoning = []string{"Weighing", " the greeting."}
	f.up.input, f.up.output = 9, 64
	req := hostedRequest("anthropic")
	req.Model = "claude-sonnet-5"
	a := f.provider.Start(context.Background(), caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	text, reply, deltas := drain(t, f.provider, caller, a.Operation)
	if text != "" || reply.Outcome != wire.ReplyOutcomeRefused || reply.Reason != ReasonReasoningOnly || reply.Usage.Output != 64 {
		t.Fatalf("text %q reply %+v", text, reply)
	}
	for _, d := range deltas {
		if d.Part != nil && strings.Contains(d.Part.Text, "Weighing") {
			t.Fatalf("thinking delivered as a part: %+v", d)
		}
	}

	// Thinking followed by text completes with the text alone.
	f.up.chunks = []string{"Hello!"}
	a = f.provider.Start(context.Background(), caller, req)
	if text, reply, _ := drain(t, f.provider, caller, a.Operation); text != "Hello!" || reply.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("text %q reply %+v", text, reply)
	}
}

func echoBody(ids ...string) map[string]any {
	var messages []map[string]any
	for _, id := range ids {
		messages = append(messages, map[string]any{"tool_calls": []map[string]any{{"id": id}}})
	}
	return map[string]any{"messages": messages}
}

func TestAReasoningEchoIsKeptForItsCallerOnly(t *testing.T) {
	var e reasoningEcho
	jan := Subject{Account: "S-1", Program: "jan"}
	e.finish(nil, jan, "h", "m", []string{"call_1"}, "private", DefaultResumeIdle)
	for _, subject := range []Subject{{Account: "S-1", Program: "other"}, {Account: "S-2", Program: "jan"}, jan} {
		body := echoBody("call_1")
		held := e.begin(body, subject, "h", "m")
		got, _ := body["messages"].([]map[string]any)[0]["reasoning_content"].(string)
		if subject == jan && got != "private" || subject != jan && got != "" {
			t.Fatal("incorrect echo scope")
		}
		e.finish(held, subject, "h", "m", nil, "", DefaultResumeIdle)
	}
}

func TestReasoningPressureReleasesOnlyIdleSets(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	defer slog.SetDefault(old)
	pressure := false
	e := reasoningEcho{pressure: func() bool { return pressure }}
	save := func(id string) { e.finish(nil, caller, "h", "m", []string{id}, "private", DefaultResumeIdle) }
	save("a")
	save("b")
	save("c")
	held := e.begin(echoBody("a", "b"), caller, "h", "m")
	e.finish(held, caller, "h", "m", nil, "", DefaultResumeIdle)
	// Shift the real last-use sets back without sleeping.
	for _, tr := range e.trace {
		tr.set.used = time.Now().Add(-2 * DefaultResumeIdle)
	}
	a, b, c := echoKey{caller.Account, caller.Program, "h", "m", "a"}, echoKey{caller.Account, caller.Program, "h", "m", "b"}, echoKey{caller.Account, caller.Program, "h", "m", "c"}
	if e.trace[b].set != e.trace[a].set {
		t.Fatal("one request split across use sets")
	}
	save("fresh")
	if len(e.trace) != 4 {
		t.Fatal("released without pressure")
	}
	pressure = true
	// A concurrent partial replay must protect the whole set.
	active := e.begin(echoBody("a", "c"), caller, "h", "m")
	if dropped, _ := e.releaseOldest(time.Now().Add(-DefaultResumeIdle)); dropped != 0 {
		t.Fatal("released part of an in-flight set")
	}
	pressure = false
	e.finish(active, caller, "h", "m", nil, "", DefaultResumeIdle)
	held = e.begin(echoBody("a", "b"), caller, "h", "m")
	e.finish(held, caller, "h", "m", nil, "", DefaultResumeIdle)
	sameTick := time.Now().Add(-2 * DefaultResumeIdle)
	e.trace[a].set.used = sameTick
	e.trace[c].set.used = sameTick
	pressure = true
	held = e.begin(echoBody("c"), caller, "h", "m")
	save("new")
	if len(e.trace) != 3 || e.trace[a] != nil || e.trace[b] != nil || e.trace[c] == nil {
		t.Fatal("lost active history or retained a partial idle set")
	}
	e.finish(held, caller, "h", "m", nil, "", DefaultResumeIdle)
	if !strings.Contains(buf.String(), "traces=2 bytes=14") {
		t.Fatal(buf.String())
	}
	buf.Reset()
	e.begin(echoBody("private-call", "private-call-2"), caller, "h", "m")
	if strings.Count(buf.String(), "\n") != 1 || !strings.Contains(buf.String(), "count=2") || strings.Contains(buf.String(), "private") {
		t.Fatal(buf.String())
	}
}

// A delta carrying the trace as both reasoning_content and reasoning (some
// vLLM versions) adds it once, so the echo is byte for byte.
func TestAChunkWithBothReasoningFieldsAddsTheTraceOnce(t *testing.T) {
	var r reasoningText
	content, reasoning := "step one", "step one"
	r.addChunk(&content, &reasoning)
	only := "step two"
	r.addChunk(nil, &only)
	if got := r.whole(); got != "step onestep two" {
		t.Fatalf("trace %q", got)
	}
}

func TestActiveReasoningKeepsHostedPrefix(t *testing.T) {
	for _, tc := range []struct {
		name        string
		turns, size int
	}{
		{"call count", 514, 8}, {"trace bytes", 5, 5 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := reasoningEcho{pressure: func() bool { return true }}
			var history [2]wire.Request
			var prefix [2][]byte
			for i := 0; i <= tc.turns; i++ {
				for chat := range history {
					req := &history[chat]
					if i == 0 {
						req.Messages = []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{{Kind: wire.PartKindText, Text: fmt.Sprint(chat)}}}}
					}
					body := openAIBody("m", *req, nil)
					held := e.begin(body, caller, "h", "m")
					raw, err := json.Marshal(body["messages"])
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.HasPrefix(raw, prefix[chat]) {
						t.Fatalf("chat %d turn %d changed an earlier message", chat, i)
					}
					prefix[chat] = raw[:len(raw)-1]
					if i == tc.turns {
						e.finish(held, caller, "h", "m", nil, "", DefaultResumeIdle)
						continue
					}
					id := fmt.Sprintf("chat-%d-call-%d", chat, i)
					e.finish(held, caller, "h", "m", []string{id}, id+strings.Repeat("x", tc.size), DefaultResumeIdle)
					req.Messages = append(req.Messages, wire.Message{Role: wire.RoleAssistant, Parts: []wire.Part{{Kind: wire.PartKindToolCall, CallID: id, Name: "read", Arguments: "{}"}}}, wire.Message{Role: wire.RoleTool, Parts: []wire.Part{{Kind: wire.PartKindToolResult, CallID: id, Text: "result"}}})
				}
			}
		})
	}
}
