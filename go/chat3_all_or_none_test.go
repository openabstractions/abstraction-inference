package inference

import (
	"encoding/json"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// thoughtSeal is a seal of origin holding thought, in the form a server of
// that wire gave it.
func thoughtSeal(origin, thought string) []wire.ChatReplay {
	b := []byte(thought)
	if origin == router.WireAnthropicMessages {
		b = []byte(`{"type":"thinking","thinking":"` + thought + `","signature":"c2lnbmVk"}`)
	}
	return []wire.ChatReplay{{Block: 0, Seal: wire.ReasoningSeal{Origin: origin, Bytes: b}}}
}

// sealedLoop is a tool loop of two steps whose turns carry their thoughts,
// but for the first turn when lost.
func sealedLoop(origin string, lost bool) []wire.ChatMessage {
	messages := []wire.ChatMessage{{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "look twice " + strings.Repeat("l", 300_000)}}}}
	for i, id := range []string{"call_1", "call_2"} {
		turn := wire.ChatMessage{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: id, Name: "look", Arguments: "{}"}}}
		if !lost || i > 0 {
			turn.Reasoning = thoughtSeal(origin, "thought "+id)
		}
		messages = append(messages, turn, wire.ChatMessage{Role: wire.RoleTool, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolResult, CallID: id, Text: "seen"}}})
	}
	return messages
}

// sentThoughts runs one chat of messages on origin's wire, the first listed
// up to listed and the rest inline, and returns the thoughts the server
// received in message order and whether the request asked it for no
// reasoning.
func sentThoughts(t *testing.T, origin string, messages []wire.ChatMessage, listed int) ([]string, bool) {
	t.Helper()
	store := &expiringTextStore{}
	f := setup(t, origin, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, client)
	if origin == router.WireAnthropicMessages {
		request.Content.Credential = "anthropic"
	}
	if listed > 0 {
		var list []byte
		for i := range messages[:listed] {
			if i > 0 {
				list = append(list, ',')
			}
			list = append(list, wire.EncodeChatMessageAt(&messages[i], 1)...)
		}
		request.Content.MessageLists = []string{store.put(append(append([]byte{'['}, list...), ']'))}
	}
	request.Content.Messages = messages[listed:]
	request.Content.Tools = []wire.ChatTool{{Name: "look", Parameters: `{"type":"object"}`}}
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
		t.Fatalf("%d bodies reached the server", len(posts))
	}
	var body struct {
		Messages           []map[string]json.RawMessage
		ReasoningEffort    string         `json:"reasoning_effort"`
		ChatTemplateKwargs map[string]any `json:"chat_template_kwargs"`
		Thinking           any            `json:"thinking"`
	}
	if err := json.Unmarshal([]byte(posts[0].body), &body); err != nil {
		t.Fatalf("%v in %.300s", err, posts[0].body)
	}
	var thoughts []string
	for _, m := range body.Messages {
		if raw, ok := m["reasoning_content"]; ok {
			var s string
			_ = json.Unmarshal(raw, &s)
			thoughts = append(thoughts, s)
		}
		var blocks []map[string]any
		if json.Unmarshal(m["content"], &blocks) == nil {
			for _, b := range blocks {
				if b["type"] == "thinking" {
					thoughts = append(thoughts, b["thinking"].(string))
				}
			}
		}
	}
	off := body.ReasoningEffort == "none" || body.ChatTemplateKwargs["enable_thinking"] == false
	return thoughts, off
}

// A chat sends a server its earlier thoughts all or none. On the
// OpenAI-compatible wire a loop whose turns all carry their thoughts sends each
// one; when one turn has lost its thought, listed or inline, the request sends
// none and reasons as asked. Anthropic's wire is sent the thoughts that remain.
// Before, a chat sent whatever thoughts it had, a mixed history no host but
// Anthropic's is shown to take.
func TestAChatSendsAllItsThoughtsOrNone(t *testing.T) {
	openai := router.WireOpenAICompatible
	if got, off := sentThoughts(t, openai, sealedLoop(openai, false), 0); strings.Join(got, ",") != "thought call_1,thought call_2" || off {
		t.Fatalf("every thought found: sent %q, reasoning off %t", got, off)
	}
	for _, listed := range []int{0, 3} {
		if got, off := sentThoughts(t, openai, sealedLoop(openai, true), listed); len(got) != 0 || off {
			t.Fatalf("one thought lost, %d messages listed: sent %q, reasoning off %t", listed, got, off)
		}
	}
	anthropic := router.WireAnthropicMessages
	if got, _ := sentThoughts(t, anthropic, sealedLoop(anthropic, true), 3); strings.Join(got, ",") != "thought call_2" {
		t.Fatalf("Anthropic with one thought lost: sent %q", got)
	}
}
