package inference

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// One chat history sent through chat@1 and through chat@3 reaches the same
// OpenAI-compatible host with the same bytes for every message before the
// newest and for the tools. A hosted
// server such as DeepSeek caches the stable start of a request; an open
// chat whose next request after the update moves from chat@1 to chat@3
// keeps that cache only when the start is unchanged. A difference here
// makes every open chat pay its whole history in full once, and is fixed in
// the chat@3 writer. The history is a tool loop behind a long system text.
func TestHostedChatV1AndV3WriteTheSameStart(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	system := strings.Repeat("You are a careful coding agent. Read before you edit, and say what you changed. ", 300)
	type part struct {
		kind                   wire.PartKind
		text, call, name, args string
	}
	type message struct {
		role  wire.Role
		parts []part
	}
	history := []message{
		{wire.RoleSystem, []part{{kind: wire.PartKindText, text: system}}},
		{wire.RoleUser, []part{{kind: wire.PartKindText, text: "Find the main function and add a test for it."}}},
		{wire.RoleAssistant, []part{{kind: wire.PartKindText, text: "I will read main.go first."},
			{kind: wire.PartKindToolCall, call: "call-1", name: "read", args: `{"path":"main.go"}`}}},
		{wire.RoleTool, []part{{kind: wire.PartKindToolResult, call: "call-1", text: "package main\n\nfunc main() {\n\tprintln(\"<hi> & bye\")\n}\n"}}},
		{wire.RoleAssistant, []part{{kind: wire.PartKindToolCall, call: "call-2", name: "grep", args: `{"pattern":"func ","path":"."}`},
			{kind: wire.PartKindToolCall, call: "call-3", name: "read", args: `{"path":"go.mod"}`}}},
		{wire.RoleTool, []part{{kind: wire.PartKindToolResult, call: "call-2", text: "main.go:3:func main() {"},
			{kind: wire.PartKindToolResult, call: "call-3", text: "module example\n\ngo 1.26\n"}}},
		{wire.RoleAssistant, []part{{kind: wire.PartKindText, text: "main.go has one function, main. I will write main_test.go."}}},
		{wire.RoleUser, []part{{kind: wire.PartKindText, text: "Go ahead."}}},
	}
	tools := [][3]string{
		{"read", "Read a file of the project.", `{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}`},
		// A schema as a client may spell it, with its own whitespace.
		{"grep", "Search the project's files.", `{ "type": "object", "properties": { "pattern": {"type": "string"}, "path": {"type": "string"} }, "required": ["pattern"] }`},
	}

	v1 := hostedRequest("openrouter")
	v1.Messages = nil
	for _, m := range history {
		out := wire.Message{Role: m.role}
		for _, p := range m.parts {
			out.Parts = append(out.Parts, wire.Part{Kind: p.kind, Text: p.text, CallID: p.call, Name: p.name, Arguments: p.args})
		}
		v1.Messages = append(v1.Messages, out)
	}
	for _, tool := range tools {
		v1.Tools = append(v1.Tools, wire.Tool{Name: tool[0], Description: tool[1], Parameters: tool[2]})
	}
	a := f.provider.Start(t.Context(), caller, v1)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("chat@1 Start: %+v", a)
	}
	if _, reply, _ := drain(t, f.provider, caller, a.Operation); reply.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("chat@1 reply %+v", reply)
	}

	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
	v3 := chat3HostedRequest(t, client)
	v3.Content.Messages = nil
	for _, m := range history {
		out := wire.ChatMessage{Role: m.role}
		for _, p := range m.parts {
			out.Parts = append(out.Parts, wire.ChatInputPart{Kind: p.kind, Text: p.text, CallID: p.call, Name: p.name, Arguments: p.args})
		}
		v3.Content.Messages = append(v3.Content.Messages, out)
	}
	for _, tool := range tools {
		v3.Content.Tools = append(v3.Content.Tools, wire.ChatTool{Name: tool[0], Description: tool[1], Parameters: tool[2]})
	}
	admission, err := client.Start(v3)
	if err != nil || admission.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("chat@3 Start: %+v %v", admission, err)
	}
	for cursor, ended := int64(0), false; !ended; {
		page, err := client.Observe(admission.Request, cursor, 256, 65536, 1000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("chat@3 observe: %+v %v", page, err)
		}
		cursor = page.Next
		for _, event := range page.Events {
			ended = ended || event.End != nil
		}
	}

	posts := f.up.posts()
	if len(posts) != 2 {
		t.Fatalf("the host received %d requests, want one per version", len(posts))
	}
	type start struct {
		Messages []json.RawMessage `json:"messages"`
		Tools    json.RawMessage   `json:"tools"`
	}
	var chat1, chat3 start
	if err := json.Unmarshal([]byte(posts[0].body), &chat1); err != nil {
		t.Fatalf("chat@1 body: %v", err)
	}
	if err := json.Unmarshal([]byte(posts[1].body), &chat3); err != nil {
		t.Fatalf("chat@3 body: %v", err)
	}
	if len(chat1.Messages) != len(chat3.Messages) || len(chat1.Messages) < 2 {
		t.Fatalf("chat@1 wrote %d messages and chat@3 %d", len(chat1.Messages), len(chat3.Messages))
	}
	for i := range chat1.Messages[:len(chat1.Messages)-1] {
		if !bytes.Equal(chat1.Messages[i], chat3.Messages[i]) {
			t.Fatalf("message %d differs:\nchat@1 %s\nchat@3 %s", i, chat1.Messages[i], chat3.Messages[i])
		}
	}
	if !bytes.Equal(chat1.Tools, chat3.Tools) {
		t.Fatalf("tools differ:\nchat@1 %s\nchat@3 %s", chat1.Tools, chat3.Tools)
	}
}
