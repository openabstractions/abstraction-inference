package inference

import (
	"encoding/json"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestStoredChatReachesAnthropic sends a chat whose earlier turns sit in a
// stored list, with a system message, and whose texts, tool call arguments
// and tool result are stored by digest, to an Anthropic upstream. The body
// carries the stored system text first in system, each stored text in its
// block, and the arguments as the tool_use input object.
func TestStoredChatReachesAnthropic(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireAnthropicMessages, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	said := "stored words é \"quoted\"\n" + strings.Repeat("x", 1_100_000)
	arguments := `{"path":"` + strings.Repeat("ü", 600_000) + `"}`
	result := "result " + strings.Repeat("ő", 600_000)
	ruling := "stored system rule"
	stored := []wire.ChatMessage{
		{Role: wire.RoleSystem, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: ruling}}},
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Digest: store.put([]byte(said))}}},
		{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: "c1", Name: "read", Digest: store.put([]byte(arguments))}}},
	}
	var list []byte
	for i := range stored {
		if i > 0 {
			list = append(list, ',')
		}
		list = append(list, wire.EncodeChatMessageAt(&stored[i], 1)...)
	}
	request := chat4HostedRequest(t, client)
	request.Content.Credential = "anthropic"
	request.Content.MessageLists = []string{store.put(append(append([]byte{'['}, list...), ']'))}
	request.Content.Messages = []wire.ChatMessage{
		{Role: wire.RoleSystem, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "own system"}}},
		{Role: wire.RoleTool, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolResult, CallID: "c1", Digest: store.put([]byte(result))}}},
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "go on"}}},
	}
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
	var body struct {
		System   string
		Messages []struct {
			Role    string
			Content []struct {
				Type    string
				Text    string
				Input   json.RawMessage
				Content string
			}
		}
	}
	if err := json.Unmarshal([]byte(posts[0].body), &body); err != nil {
		t.Fatalf("%v in %.300s", err, posts[0].body)
	}
	if body.System != ruling+"\n\nown system" {
		t.Fatalf("system %q", body.System)
	}
	if len(body.Messages) != 4 {
		t.Fatalf("%d messages", len(body.Messages))
	}
	if m := body.Messages[0]; m.Role != "user" || len(m.Content) != 1 || m.Content[0].Text != said {
		t.Fatalf("the stored text arrived as %+v", m.Role)
	}
	if m := body.Messages[1]; m.Role != "assistant" || len(m.Content) != 1 || m.Content[0].Type != "tool_use" || string(m.Content[0].Input) != arguments {
		t.Fatalf("the stored arguments arrived as %s %d bytes", m.Role, len(m.Content))
	}
	if m := body.Messages[2]; m.Role != "user" || len(m.Content) != 1 || m.Content[0].Type != "tool_result" || m.Content[0].Content != result {
		t.Fatalf("the stored tool result arrived as %s", m.Role)
	}
}

// TestCacheMarkerOnAListedMessageReachesAnthropic sends a chat whose system
// prompt and first turns sit in a stored list, with cache marks on the
// system prompt, on the last listed message and on the inline one, counted
// in travel order. The Anthropic body carries each
// mark on its block. The same list sent first without marks has its length
// remembered; the marked chat still travels whole.
func TestCacheMarkerOnAListedMessageReachesAnthropic(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireAnthropicMessages, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	text := func(role wire.Role, s string) wire.ChatMessage {
		return wire.ChatMessage{Role: role, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: s}}}
	}
	stored := []wire.ChatMessage{
		text(wire.RoleSystem, "stored system rule"),
		text(wire.RoleUser, "first "+strings.Repeat("f", 300_000)),
		text(wire.RoleAssistant, "answer"),
		text(wire.RoleUser, "last listed "+strings.Repeat("l", 300_000)),
	}
	var list []byte
	for i := range stored {
		if i > 0 {
			list = append(list, ',')
		}
		list = append(list, wire.EncodeChatMessageAt(&stored[i], 1)...)
	}
	digest := store.put(append(append([]byte{'['}, list...), ']'))
	const oneHour, fiveMinutes = `{"type":"ephemeral","ttl":"1h"}`, `{"type":"ephemeral"}`
	sent := 0
	send := func(key, marks string) string {
		t.Helper()
		request := chat4HostedRequest(t, client)
		request.Identity.Key = key
		request.Content.Credential = "anthropic"
		request.Content.MessageLists = []string{digest}
		request.Content.Messages = []wire.ChatMessage{text(wire.RoleAssistant, "inline answer"), text(wire.RoleUser, "go on")}
		if marks != "" {
			request.Content.Extensions = map[string]string{anthropicCacheExtension: marks}
			request.Content.RequiredExtensions = []string{anthropicCacheExtension}
		}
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
		if sent++; len(posts) != sent {
			t.Fatalf("chat %q: %d bodies reached Anthropic after %d chats", key, len(posts), sent)
		}
		return posts[len(posts)-1].body
	}
	send("unmarked", "")
	// 0 is the stored system prompt, 3 the last listed message, 5 the inline
	// "go on"; 9 names no message and is dropped.
	raw := send("marked", `{"messages":{"0":{"0":` + oneHour + `},"3":{"0":` + fiveMinutes + `},"5":{"0":` + fiveMinutes + `},"9":{"0":` + fiveMinutes + `}}}`)
	type block struct {
		Text  string
		Cache json.RawMessage `json:"cache_control"`
	}
	var body struct {
		System   []block
		Messages []struct {
			Role    string
			Content []block
		}
	}
	if err := json.Unmarshal([]byte(raw), &body); err != nil {
		t.Fatalf("%v in %.300s", err, raw)
	}
	if len(body.System) != 1 || body.System[0].Text != "stored system rule" || string(body.System[0].Cache) != oneHour {
		t.Fatalf("system %+v", body.System)
	}
	if len(body.Messages) != 5 {
		t.Fatalf("%d messages", len(body.Messages))
	}
	for i, want := range []string{"", "", fiveMinutes, "", fiveMinutes} {
		m := body.Messages[i]
		if len(m.Content) != 1 || string(m.Content[0].Cache) != want {
			t.Fatalf("message %d (%s %.20q) carries cache_control %s, want %q", i, m.Role, m.Content[0].Text, m.Content[0].Cache, want)
		}
	}
}

// A listed assistant turn that called a tool and carries its signed
// thinking reaches Anthropic with the thinking block ahead of the tool use.
func TestSealOfAListedToolTurnReachesAnthropic(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireAnthropicMessages, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	const thinking = `{"type":"thinking","thinking":"Look first.","signature":"c2lnbmVk"}`
	stored := []wire.ChatMessage{
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "look " + strings.Repeat("l", 300_000)}}},
		{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: "toolu_1", Name: "look", Arguments: `{"at":"here"}`}},
			Reasoning: []wire.ChatReplay{{Block: 0, Seal: wire.ReasoningSeal{Origin: router.WireAnthropicMessages, Bytes: []byte(thinking)}}}},
	}
	var list []byte
	for i := range stored {
		if i > 0 {
			list = append(list, ',')
		}
		list = append(list, wire.EncodeChatMessageAt(&stored[i], 1)...)
	}
	request := chat4HostedRequest(t, client)
	request.Content.Credential = "anthropic"
	request.Content.MessageLists = []string{store.put(append(append([]byte{'['}, list...), ']'))}
	request.Content.Messages = []wire.ChatMessage{
		{Role: wire.RoleTool, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolResult, CallID: "toolu_1", Text: "seen"}}},
	}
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
		t.Fatalf("%d bodies reached Anthropic", len(posts))
	}
	var body struct {
		Messages []struct {
			Role    string
			Content []map[string]any
		}
	}
	if err := json.Unmarshal([]byte(posts[0].body), &body); err != nil {
		t.Fatalf("%v in %.300s", err, posts[0].body)
	}
	if len(body.Messages) != 3 {
		t.Fatalf("%d messages reached Anthropic", len(body.Messages))
	}
	turn := body.Messages[1]
	if turn.Role != "assistant" || len(turn.Content) != 2 || turn.Content[0]["type"] != "thinking" || turn.Content[0]["signature"] != "c2lnbmVk" ||
		turn.Content[0]["thinking"] != "Look first." || turn.Content[1]["type"] != "tool_use" || turn.Content[1]["id"] != "toolu_1" {
		t.Fatalf("the listed tool turn reached Anthropic as %v", turn)
	}
}
