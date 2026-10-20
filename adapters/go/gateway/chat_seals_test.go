package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
	digestfmt "github.com/openabstractions/abstraction-storage/go/digest"
)

// The reasoning of a turn that called a tool goes back to the model with
// that turn when the turn lands in a stored list, though the body names its
// model only after 2 MiB of messages.
func TestSealOfAListedToolTurnReachesTheModel(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	tools := `"tools":[{"type":"function","function":{"name":"look","parameters":{"type":"object"}}}]`
	code, out := postChat(t, f, `{"model":"`+model+`",`+tools+`,"messages":[{"role":"user","content":"think and call"}]}`)
	calls, _ := out["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)["tool_calls"].([]any)
	if code != http.StatusOK || len(calls) != 1 {
		t.Fatalf("first turn: %d %v", code, out)
	}
	messages := []any{
		map[string]any{"role": "user", "content": "think and call"},
		map[string]any{"role": "assistant", "content": "", "tool_calls": calls},
		map[string]any{"role": "tool", "tool_call_id": "call_think", "content": "seen"},
	}
	// What follows the tool turn passes one frame, so the turn is listed.
	for i := range 5 {
		messages = append(messages, map[string]any{"role": "user", "content": fmt.Sprintf("%d %s", i, strings.Repeat("w", 400<<10))})
	}
	raw, _ := json.Marshal(messages)
	code, out = postChat(t, f, `{`+tools+`,"messages":`+string(raw)+`,"model":"`+model+`"}`)
	if code != http.StatusOK {
		t.Fatalf("second turn: %d %v", code, out)
	}
	sent := sentUpstream(t, f)["messages"].([]any)
	turn := sent[1].(map[string]any)
	if turn["role"] != "assistant" || turn["reasoning_content"] != "Planning the call." {
		t.Fatalf("the listed tool turn reached the model as %v", turn)
	}
}

// 60,000 messages of 400 characters, 24 MiB, travel whether the body names
// its model before or after them, in every dialect.
func TestManyMessagesBeforeTheModelTravel(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	var b strings.Builder
	for i := range 60000 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"role":"user","content":"%05d %s"}`, i, strings.Repeat("m", 394))
	}
	messages := `"messages":[` + b.String() + `]`
	for _, c := range []struct{ path, rest string }{
		{"/v1/chat/completions", ``},
		{"/v1/messages", `"max_tokens":8,`},
		{"/api/chat", `"stream":false,`},
	} {
		for order, body := range map[string]string{
			"model first": `{"model":"` + model + `",` + c.rest + messages + `}`,
			"model last":  `{` + c.rest + messages + `,"model":"` + model + `"}`,
		} {
			if got := answerOf(t, f, c.path, body); got != "200" {
				t.Errorf("%s, %s: %s", c.path, order, got)
			}
		}
	}
}

// Two chats of one program whose host numbers its calls call_0 in every
// reply keep their own seals; a turn sent back the way the AI SDK or a
// Python client writes it again finds its seal; two chats with other words
// and the same call_0 read_file reply each get their own thought; a chat
// whose reply had no seal gets none.
func TestTwoChatsWithCallZeroKeepTheirOwnSeals(t *testing.T) {
	var echo sealEcho
	subject := inference.Subject{Account: "a", Program: "/apps/coder"}
	const written = `{"path": "a/b.py", "line": 1.0, "big": 1e2, "note": "é<\u00e9>\/"}`
	seal := func(s string) []wire.ReasoningSeal { return []wire.ReasoningSeal{{Origin: "test", Bytes: []byte(s)}} }
	user := func(words string) wire.ChatMessage {
		return wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: words}}}
	}
	// asked is the chain over a request of one user message, as the window
	// keeps it while the reply runs.
	asked := func(words string) sealChain {
		var s sealing
		m := user(words)
		echo.attachMessage(subject, &s, &m)
		return s.chain
	}
	remember := func(words, name, arguments, thought string) {
		echo.remember(subject, listen.RequestCaller{}, "m", asked(words), callsTurn([]toolCall{{"call_0", name, arguments}}), seal(thought), false)
	}
	remember("edit b", "edit", written, "first")
	remember("edit c", "edit", `{"path":"c.py"}`, "second")
	remember("explain this project", "read_file", `{"path":"README.md"}`, "explain")
	remember("review this project", "read_file", `{"path":"README.md"}`, "review")
	remember("big id", "edit", `{"id":12345678901234567890}`, "big")
	sealOf := func(who inference.Subject, words, name, arguments string) string {
		var s sealing
		messages := []wire.ChatMessage{user(words), {Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: "call_0", Name: name, Arguments: arguments}}}}
		for i := range messages {
			echo.attachMessage(who, &s, &messages[i])
		}
		out := ""
		for _, r := range messages[1].Reasoning {
			out += string(r.Seal.Bytes)
		}
		return out
	}
	for client, arguments := range map[string]string{
		"as the model wrote them":        written,
		"AI SDK (JSON.stringify)":        `{"path":"a/b.py","line":1,"big":100,"note":"é<é>/"}`,
		"Python json.dumps":              `{"path": "a/b.py", "line": 1.0, "big": 100.0, "note": "\u00e9<\u00e9>/"}`,
		"Python json.dumps, keys sorted": `{"big": 100.0, "line": 1.0, "note": "é<é>/", "path": "a/b.py"}`,
	} {
		if got := sealOf(subject, "edit b", "edit", arguments); got != "first" {
			t.Errorf("%s: the first chat's turn carries %q", client, got)
		}
	}
	if got := sealOf(subject, "edit c", "edit", `{ "path" : "c.py" }`); got != "second" {
		t.Errorf("the second chat's turn carries %q", got)
	}
	for words, thought := range map[string]string{"explain this project": "explain", "review this project": "review"} {
		if got := sealOf(subject, words, "read_file", `{"path":"README.md"}`); got != thought {
			t.Errorf("%q: the read_file turn carries %q", words, got)
		}
	}
	// An integer past 2^53: Python sends it back as written, JSON.stringify
	// as the nearest double; both find the seal.
	for client, arguments := range map[string]string{
		"Python json.dumps":       `{"id": 12345678901234567890}`,
		"AI SDK (JSON.stringify)": `{"id":12345678901234567000}`,
	} {
		if got := sealOf(subject, "big id", "edit", arguments); got != "big" {
			t.Errorf("big integer, %s: the turn carries %q", client, got)
		}
	}
	// A chat whose reply had no seal: its call_0 turn gets none, though
	// other chats keep seals under call_0.
	if got := sealOf(subject, "edit d", "edit", `{"path":"d.py"}`); got != "" {
		t.Errorf("a turn whose reply had no seal carries %q", got)
	}
	if got := sealOf(inference.Subject{Account: "a", Program: "/apps/other"}, "edit b", "edit", written); got != "" {
		t.Errorf("another program's turn carries %q", got)
	}
}

// The seal key's argument form is RFC 8785 (JCS): each row's want is what
// JSON.stringify wrote for the row in Node 24, keys then sorted by UTF-16
// code units.
func TestSealArgumentsTakeTheJCSForm(t *testing.T) {
	for _, row := range []struct{ arguments, want string }{
		{`{"b":1, "a":2}`, `{"a":2,"b":1}`},
		{`{"n":12345678901234567890}`, `{"n":12345678901234567000}`},
		{`{"n":12345678901234567000}`, `{"n":12345678901234567000}`},
		{`{"n":1e20}`, `{"n":100000000000000000000}`},
		{`{"n":1e21}`, `{"n":1e+21}`},
		{`{"n":0.000001}`, `{"n":0.000001}`},
		{`{"n":1e-7}`, `{"n":1e-7}`},
		{`{"n":-0.0}`, `{"n":0}`},
		{`{"n":1.5e300}`, `{"n":1.5e+300}`},
		{`[1.0,100.0,3.14,-2.50]`, `[1,100,3.14,-2.5]`},
		{`{"s":"\u2028<\u00e9>\/\u0001\u001f\b\t"}`, "{\"s\":\"\u2028<\u00e9>/\\u0001\\u001f\\b\\t\"}"},
		// U+1F600 is a surrogate pair, D83D, which sorts before FB33.
		{`{"\ufb33":2,"\ud83d\ude00":1}`, "{\"\U0001F600\":1,\"\uFB33\":2}"},
		{`not json`, `not json`},
		{`{"n":1e400}`, `{"n":1e400}`},
	} {
		if got := canonicalArguments(row.arguments); got != row.want {
			t.Errorf("%s: %s, want %s", row.arguments, got, row.want)
		}
	}
}

// toolLoop is a first turn's tool call answered with its result, after
// head: the next request of a tool loop.
func toolLoop(t *testing.T, f *fixture, head []any) []any {
	t.Helper()
	tools := `"tools":[{"type":"function","function":{"name":"look","parameters":{"type":"object"}}}]`
	first, _ := json.Marshal(head)
	code, out := postChat(t, f, `{"model":"`+model+`",`+tools+`,"messages":`+string(first)+`}`)
	calls, _ := out["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)["tool_calls"].([]any)
	if code != http.StatusOK || len(calls) != 1 {
		t.Fatalf("first turn: %d %v", code, out)
	}
	return append(head,
		map[string]any{"role": "assistant", "content": "", "tool_calls": calls},
		map[string]any{"role": "tool", "tool_call_id": "call_think", "content": "seen"})
}

// sendLoop sends messages with the loop's tools and returns the assistant
// tool turn as it reached the model, and the body.
func sendLoop(t *testing.T, f *fixture, messages []any, at int) (map[string]any, map[string]any) {
	t.Helper()
	tools := `"tools":[{"type":"function","function":{"name":"look","parameters":{"type":"object"}}}]`
	raw, _ := json.Marshal(messages)
	code, out := postChat(t, f, `{`+tools+`,"messages":`+string(raw)+`,"model":"`+model+`"}`)
	if code != http.StatusOK {
		t.Fatalf("next turn: %d %v", code, out)
	}
	body := sentUpstream(t, f)
	return body["messages"].([]any)[at].(map[string]any), body
}

// reasoningOff reports whether body asked the model for no reasoning, in
// either switch the OpenAI-compatible wire has.
func reasoningOff(body map[string]any) bool {
	if kwargs, ok := body["chat_template_kwargs"].(map[string]any); ok && kwargs["enable_thinking"] == false {
		return true
	}
	return body["reasoning_effort"] == "none"
}

// A loop whose history holds a picture finds its seal when the next request
// passes one frame and the gateway stages the picture by digest.
func TestSealFoundWhenTheChatCrossesOneFrame(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	messages := toolLoop(t, f, []any{map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "text", "text": "think and call"},
		map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + onePixelPNG}},
	}}})
	for i := range 5 {
		messages = append(messages, map[string]any{"role": "user", "content": fmt.Sprintf("%d %s", i, strings.Repeat("w", 400<<10))})
	}
	turn, body := sendLoop(t, f, messages, 1)
	if turn["role"] != "assistant" || turn["reasoning_content"] != "Planning the call." || reasoningOff(body) {
		t.Fatalf("the tool turn reached the model as %v", turn)
	}
}

// OpenCode writes today's date into its system prompt on every step. A step
// past midnight finds no seal for the newest tool turn. On the
// OpenAI-compatible wire the turn travels without its thought and the
// request reasons as asked: only Anthropic's wire refuses a tool turn
// without its thinking.
func TestNewDateInALoopSendsTheTurnWithoutItsThought(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	user := map[string]any{"role": "user", "content": "think and call"}
	messages := toolLoop(t, f, []any{map[string]any{"role": "system", "content": "Today's date: Mon Dec 21 2026"}, user})
	turn, body := sendLoop(t, f, messages, 2)
	if turn["reasoning_content"] != "Planning the call." || reasoningOff(body) {
		t.Fatalf("on the same day the tool turn reached the model as %v", turn)
	}
	messages[0] = map[string]any{"role": "system", "content": "Today's date: Tue Dec 22 2026"}
	turn, body = sendLoop(t, f, messages, 2)
	if _, sealed := turn["reasoning_content"]; sealed || reasoningOff(body) {
		t.Fatalf("past midnight the tool turn reached the model as %v, reasoning off %t", turn, reasoningOff(body))
	}
}

// A newest tool turn without its seal turns reasoning off for a model whose
// seals came from a route on Anthropic's wire, and for no other: the
// provider sends any other wire a chat's earlier thoughts all or none.
func TestReasoningOffOnlyOnAnthropicsWire(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	echo := &f.window.echo
	who := inference.Subject{Account: "a", Program: "/apps/p"}
	for _, c := range []struct {
		origin string
		off    bool
	}{{router.WireAnthropicMessages, true}, {router.WireOpenAICompatible, false}} {
		model := "model on " + c.origin
		echo.remember(who, listen.PairedCaller("p"), model, sealChain{}, callsTurn([]toolCall{{"kept", "look", "{}"}}), []wire.ReasoningSeal{{Origin: c.origin, Bytes: []byte("t")}}, false)
		req := &wire.RequestV4{Target: wire.ChatTarget{Model: model}}
		echo.settle(who, &sealing{missed: 1, first: "lost", newestMissed: true}, req)
		off := req.Content.Options != nil && req.Content.Options.Reasoning != nil && req.Content.Options.Reasoning.Level == wire.ChatReasoningLevelNone
		if off != c.off {
			t.Fatalf("%s: reasoning off %t, want %t", c.origin, off, c.off)
		}
	}
	// A model served on both wires, Anthropic's first, keeps knowing it.
	const both = "model on both wires"
	for _, origin := range []string{router.WireAnthropicMessages, router.WireOpenAICompatible} {
		echo.remember(who, listen.PairedCaller("p"), both, sealChain{}, callsTurn([]toolCall{{"kept on " + origin, "look", "{}"}}), []wire.ReasoningSeal{{Origin: origin, Bytes: []byte("t")}}, false)
	}
	req := &wire.RequestV4{Target: wire.ChatTarget{Model: both}}
	echo.settle(who, &sealing{missed: 1, first: "lost", newestMissed: true}, req)
	if req.Content.Options == nil || req.Content.Options.Reasoning == nil || req.Content.Options.Reasoning.Level != wire.ChatReasoningLevelNone {
		t.Fatal("a model whose seals came on both wires kept its reasoning on")
	}
}

// A plain answer's thought is kept like a tool turn's, so a chat that
// answered once and then runs a tool loop sends DeepSeek's wire all its
// thoughts. Before, only tool turns were sealed, and the all-or-none rule
// then sent such a chat none. Once the plain answer's seal is pushed out,
// the chat sends none, and the audit names the tool turn's as
// incomplete_history.
func TestATextAnswerKeepsItsThought(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	first := map[string]any{"role": "user", "content": "think first"}
	code, out := postChat(t, f, `{"model":"`+model+`","messages":[{"role":"user","content":"think first"}]}`)
	answer, _ := out["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)["content"].(string)
	if code != http.StatusOK || answer != "Thought through" {
		t.Fatalf("plain answer: %d %v", code, out)
	}
	messages := toolLoop(t, f, []any{first, map[string]any{"role": "assistant", "content": answer},
		map[string]any{"role": "user", "content": "think and call"}})
	_, body := sendLoop(t, f, messages, 1)
	sent := body["messages"].([]any)
	plain, turn := sent[1].(map[string]any), sent[3].(map[string]any)
	if plain["reasoning_content"] != "Weighing it." || turn["reasoning_content"] != "Planning the call." || reasoningOff(body) {
		t.Fatalf("the plain answer reached the model as %v and the tool turn as %v, reasoning off %t", plain, turn, reasoningOff(body))
	}
	omitted := func() (reasons []string) {
		for _, r := range f.logged() {
			if r.Outcome == "seal_omitted" {
				reasons = append(reasons, r.Reason)
			}
		}
		return reasons
	}
	if got := omitted(); len(got) != 0 {
		t.Fatalf("a chat that sent every thought audited omissions %q", got)
	}
	// The plain answer's seal goes, and so does the loop's own answer's,
	// which holds the same thought and is not in the request sent again.
	echo := &f.window.echo
	echo.mu.Lock()
	pushed := 0
	for _, k := range echo.seals {
		if len(k.seals) == 1 && string(k.seals[0].Bytes) == "Weighing it." {
			echo.forget(k)
			pushed++
		}
	}
	echo.mu.Unlock()
	if pushed == 0 {
		t.Fatal("no kept seal holds the plain answer's thought")
	}
	_, body = sendLoop(t, f, messages, 1)
	sent = body["messages"].([]any)
	plain, turn = sent[1].(map[string]any), sent[3].(map[string]any)
	_, plainSealed := plain["reasoning_content"]
	_, turnSealed := turn["reasoning_content"]
	if plainSealed || turnSealed || reasoningOff(body) {
		t.Fatalf("after a push-out the plain answer reached the model as %v and the tool turn as %v, reasoning off %t", plain, turn, reasoningOff(body))
	}
	if got := omitted(); !slices.Equal(got, []string{string(wire.SealOmissionIncompleteHistory)}) {
		t.Fatalf("the audit named the left-out seals %q, want the tool turn's as incomplete_history", got)
	}
}

// Every assistant turn has one framed digest: a
// text that spells a tool turn's fields finds no seal of that turn; a tool
// turn kept with content "" finds its seal when the client sends it back
// with content null; a text staged by digest still moves the prefix chain.
func TestATextThatSpellsAToolTurnGetsNoSeal(t *testing.T) {
	var echo sealEcho
	who := inference.Subject{Account: "a", Program: "/apps/coder"}
	ask := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "look"}}}
	var asked sealing
	echo.attachMessage(who, &asked, &ask)
	call := wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: "call_0", Name: "look", Arguments: "{}"}
	echo.remember(who, listen.RequestCaller{}, "m", asked.chain, turnDigest([]wire.ChatInputPart{{Kind: wire.PartKindText}, call}), []wire.ReasoningSeal{{Origin: "test", Bytes: []byte("called")}}, false)
	sealOf := func(turn wire.ChatMessage) string {
		var s sealing
		messages := []wire.ChatMessage{ask, turn}
		for i := range messages {
			echo.attachMessage(who, &s, &messages[i])
		}
		out := ""
		for _, r := range messages[1].Reasoning {
			out += string(r.Seal.Bytes)
		}
		return out
	}
	if got := sealOf(wire.ChatMessage{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{call}}); got != "called" {
		t.Fatalf("the tool turn sent back with content null carries %q", got)
	}
	var preimage bytes.Buffer
	for _, field := range []string{"call_0", "look", "{}"} {
		var n [8]byte
		n[7] = byte(len(field))
		preimage.Write(n[:])
		preimage.WriteString(field)
	}
	for _, text := range []string{preimage.String(), "tool_call" + preimage.String(), turnDigest([]wire.ChatInputPart{call})} {
		if got := sealOf(wire.ChatMessage{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: text}}}); got != "" {
			t.Fatalf("a text that spells the tool turn carries %q", got)
		}
	}
	stagedCall := func(digest string) string {
		return turnDigest([]wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: "call_0", Name: "look", Digest: digest}})
	}
	if stagedCall(digestfmt.Hex(make([]byte, 32))) == stagedCall(digestfmt.Hex(bytes.Repeat([]byte{1}, 32))) {
		t.Fatal("two calls with other staged arguments share a turn digest")
	}
	zero := digestfmt.Hex(make([]byte, 32))
	for _, literal := range []string{zero, "arguments:" + zero, "staged" + zero} {
		if turnDigest([]wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: "call_0", Name: "look", Arguments: literal}}) == stagedCall(zero) {
			t.Fatalf("literal arguments %q spell staged ones", literal)
		}
	}
	var staged, empty sealChain
	staged.add(&wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Digest: digestfmt.Hex(make([]byte, 32))}}})
	empty.add(&wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText}}})
	if staged.sum == empty.sum {
		t.Fatal("a text staged by digest left the prefix chain where an empty text leaves it")
	}
}

// A reply of text, thought, text and a call keeps its seal under its texts
// joined ahead of the call, as the gateway's writer sends it: the turn finds
// its seal when it comes back as one string plus the call, as two text
// parts plus the call, and with an empty text between them.
func TestAnInterleavedReplyFindsItsSealInEveryShape(t *testing.T) {
	var echo sealEcho
	who := inference.Subject{Account: "a", Program: "/apps/coder"}
	ask := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "look"}}}
	var asked sealing
	echo.attachMessage(who, &asked, &ask)
	var reply replyEcho
	for _, p := range []wire.ChatPart{
		{Block: 0, Kind: wire.ChatPartKindText, Text: "Let me "},
		{Block: 0, Kind: wire.ChatPartKindText, Text: "check"},
		{Block: 1, Kind: wire.ChatPartKindReasoning, Text: "Which file?"},
		{Block: 1, Kind: wire.ChatPartKindReasoning, Seal: &wire.ReasoningSeal{Origin: "test", Bytes: []byte("between")}},
		{Block: 2, Kind: wire.ChatPartKindText, Text: " the file"},
		{Block: 3, Kind: wire.ChatPartKindToolCall, CallID: "call_0", Name: "look", Arguments: `{"path":`},
		{Block: 3, Kind: wire.ChatPartKindToolCall, Arguments: `"a.py"}`},
	} {
		reply.add(&p)
	}
	turn, calls := reply.turn()
	if !calls {
		t.Fatal("the reply's call was not seen")
	}
	echo.remember(who, listen.RequestCaller{}, "m", asked.chain, turn, reply.seals, false)
	call := wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: "call_0", Name: "look", Arguments: `{"path": "a.py"}`}
	text := func(s string) wire.ChatInputPart { return wire.ChatInputPart{Kind: wire.PartKindText, Text: s} }
	for shape, parts := range map[string][]wire.ChatInputPart{
		"one string":            {text("Let me check the file"), call},
		"two text parts":        {text("Let me check"), text(" the file"), call},
		"an empty text between": {text("Let me check"), text(""), text(" the file"), call},
	} {
		var s sealing
		messages := []wire.ChatMessage{ask, {Role: wire.RoleAssistant, Parts: parts}}
		for i := range messages {
			echo.attachMessage(who, &s, &messages[i])
		}
		if len(messages[1].Reasoning) != 1 || string(messages[1].Reasoning[0].Seal.Bytes) != "between" {
			t.Errorf("%s: the turn carries %v", shape, messages[1].Reasoning)
		}
	}
}

// Two chats with the same words under other system texts are two chats: the
// second does not get the first one's thought.
func TestSameWordsOtherSystemTextGetNoSeal(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	user := map[string]any{"role": "user", "content": "think and call"}
	messages := toolLoop(t, f, []any{map[string]any{"role": "system", "content": "You review code."}, user})
	messages[0] = map[string]any{"role": "system", "content": "You write tests."}
	turn, _ := sendLoop(t, f, messages, 2)
	if _, sealed := turn["reasoning_content"]; sealed {
		t.Fatalf("the other chat's tool turn carries the first chat's thought: %v", turn)
	}
}

// The chain the window keeps for a running request on /v1/chat/completions
// is gone after each way the request ends: answered, failed at the host,
// dropped by the client, and cancelled.
func TestEveryEndReleasesTheRequestsChain(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	subject := inference.Subject{Account: account(t), Program: "/apps/vision-client"}
	emptied := func(way string) {
		t.Helper()
		for {
			f.window.echo.mu.Lock()
			n := len(f.window.echo.asked)
			f.window.echo.mu.Unlock()
			if n == 0 {
				return
			}
			select {
			case <-t.Context().Done():
				t.Fatalf("%s: %d chains kept", way, n)
			default:
				runtime.Gosched()
			}
		}
	}
	if code, out := postChat(t, f, `{"model":"`+model+`","messages":[{"role":"user","content":"hello"}]}`); code != http.StatusOK {
		t.Fatalf("answered: %d %v", code, out)
	}
	emptied("answered")
	if code, _ := postChat(t, f, `{"model":"`+model+`","messages":[{"role":"user","content":"too long for the model"}]}`); code == http.StatusOK {
		t.Fatal("the host's refusal answered 200")
	}
	emptied("failed")
	for _, way := range []string{"dropped", "cancelled"} {
		ctx, cancel := context.WithCancel(t.Context())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.base+"/v1/chat/completions",
			strings.NewReader(`{"model":"`+model+`","stream":true,"messages":[{"role":"user","content":"answer until stopped"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer oalk-fields")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		// The first chunk names the request: chatcmpl-<id>.
		var first struct{ ID string }
		line, err := bufio.NewReader(resp.Body).ReadString('\n')
		if err != nil || json.Unmarshal([]byte(strings.TrimPrefix(strings.TrimSpace(line), "data: ")), &first) != nil {
			t.Fatalf("%s: first line %q %v", way, line, err)
		}
		if way == "cancelled" {
			f.window.cfg.Chat.CancelV3(t.Context(), subject, strings.TrimPrefix(first.ID, "chatcmpl-"))
			io.Copy(io.Discard, resp.Body)
		}
		cancel()
		resp.Body.Close()
		emptied(way)
	}
}

// half is one seal of 512 KiB.
var half = []wire.ReasoningSeal{{Origin: "t", Bytes: bytes.Repeat([]byte("t"), 512<<10-1)}}

// lookTurn is an assistant turn that calls look under id.
func lookTurn(id string) *wire.ChatMessage {
	return &wire.ChatMessage{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: id, Name: "look", Arguments: "{}"}}}
}

// keepLook keeps one reply of who's seals under its look call id.
func keepLook(echo *sealEcho, who inference.Subject, caller listen.RequestCaller, id string, seals []wire.ReasoningSeal) {
	echo.remember(who, caller, "m", sealChain{}, callsTurn([]toolCall{{id, "look", "{}"}}), seals, false)
}

// carries reports whether who's look turn id carries its thought, which
// counts as a use of the seal.
func carries(echo *sealEcho, who inference.Subject, id string) bool {
	var s sealing
	m := lookTurn(id)
	echo.attachMessage(who, &s, m)
	return len(m.Reasoning) > 0
}

// fillSeals keeps n replies of who's seals, each under its own call;
// finished marks each one's tool loop finished.
func fillSeals(echo *sealEcho, who inference.Subject, caller listen.RequestCaller, name string, n int64, finished bool) {
	for i := range n {
		id := fmt.Sprintf("%s %d", name, i)
		keepLook(echo, who, caller, id, half)
		if finished {
			echo.finish([]string{sealKey(who, sealChain{}, callsTurn([]toolCall{{id, "look", "{}"}}))})
		}
	}
}

// sealsHeldBy is the seal bytes caller keeps.
func sealsHeldBy(echo *sealEcho, caller listen.RequestCaller) int64 {
	echo.mu.Lock()
	defer echo.mu.Unlock()
	if c := echo.holders[caller]; c != nil {
		return c.bytes
	}
	return 0
}

// sealBytes is every seal byte the echo keeps.
func sealBytes(echo *sealEcho) int64 {
	echo.mu.Lock()
	defer echo.mu.Unlock()
	n := int64(0)
	for _, c := range echo.holders {
		n += c.bytes
	}
	return n
}

// A caller that fills its own share with its loops' seals pushes out only
// its own, finished first, and another caller's running loop keeps its thought.
func TestAFullCallerKeepsAnothersThought(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	echo := &f.window.echo
	share := f.window.cfg.Requests.CallerShareBytes()
	first, second := inference.Subject{Account: "a", Program: "/apps/first"}, inference.Subject{Account: "a", Program: "/apps/second"}
	keepLook(echo, first, listen.PairedCaller("first"), "running", half)
	keepLook(echo, second, listen.PairedCaller("second"), "finished", half)
	echo.finish([]string{sealKey(second, sealChain{}, callsTurn([]toolCall{{"finished", "look", "{}"}}))})
	keepLook(echo, second, listen.PairedCaller("second"), "loop", half)
	fillSeals(echo, second, listen.PairedCaller("second"), "more", share/int64(len(half[0].Bytes)+1)-1, false)
	if !carries(echo, first, "running") {
		t.Fatal("the first caller's running loop lost its thought")
	}
	if carries(echo, second, "finished") {
		t.Fatal("the second caller's finished seal stayed while its share was full")
	}
	if !carries(echo, second, "loop") {
		t.Fatal("the second caller's running loop lost its thought before its finished one went")
	}
}

// Seals never hold a request up: when two programs' seals fill the request
// table, a third program's large request runs at once, and so does one of
// the programs' own.
func TestSealsNeverHoldARequestUp(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	echo, table := &f.window.echo, f.window.cfg.Requests
	perShare := table.CallerShareBytes() / int64(len(half[0].Bytes)+1)
	a, b := inference.Subject{Account: "a", Program: "/apps/a"}, inference.Subject{Account: "a", Program: "/apps/b"}
	fillSeals(echo, a, listen.PairedCaller("a"), "a", perShare, false)
	fillSeals(echo, b, listen.PairedCaller("b"), "b", perShare, false)
	full := sealBytes(echo)
	if full != 2*table.CallerShareBytes() {
		t.Fatalf("two programs keep %d seal bytes, not two whole shares", full)
	}
	large := 2 * int64(listen.DefaultMaxFrame)
	third, err := table.Take(listen.PairedCaller("c"), large)
	if err != nil {
		t.Fatalf("a third program's large request waited for seals: %v", err)
	}
	defer third()
	if sealBytes(echo) == full {
		t.Fatal("the third program's request found room without the seals'")
	}
	own, err := table.Take(listen.PairedCaller("b"), large)
	if err != nil {
		t.Fatalf("a program's own large request waited for its seals: %v", err)
	}
	own()
	if sealsHeldBy(echo, listen.PairedCaller("a")) == 0 || sealsHeldBy(echo, listen.PairedCaller("b")) == 0 {
		t.Error("the requests took more seals than they needed")
	}
}

// A request that needs room takes it from finished loops' seals anywhere before a
// running loop loses its thought.
func TestARunningLoopLosesItsThoughtLast(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	echo, table := &f.window.echo, f.window.cfg.Requests
	perShare := table.CallerShareBytes() / int64(len(half[0].Bytes)+1)
	a, b := inference.Subject{Account: "a", Program: "/apps/a"}, inference.Subject{Account: "a", Program: "/apps/b"}
	keepLook(echo, a, listen.PairedCaller("a"), "running", half)
	fillSeals(echo, a, listen.PairedCaller("a"), "a", perShare-1, true)
	fillSeals(echo, b, listen.PairedCaller("b"), "b", perShare, true)
	whole := table.CallerShareBytes()
	first, err := table.Take(listen.PairedCaller("c"), whole)
	if err != nil {
		t.Fatalf("a request as large as a share waited for seals: %v", err)
	}
	defer first()
	if !carries(echo, a, "running") {
		t.Fatal("a running loop lost its thought while finished loops' seals stayed")
	}
	second, err := table.Take(listen.PairedCaller("d"), whole)
	if err != nil {
		t.Fatalf("a second request as large as a share waited for seals: %v", err)
	}
	defer second()
	if carries(echo, a, "running") {
		t.Error("the running loop kept its thought in a table its requests need whole")
	}
	if sealBytes(echo) != 0 {
		t.Error("seals stayed after a running loop lost its thought")
	}
}

// A text answer's thought counts against its caller like a loop's and is
// kept as a finished loop's: in a share its running loops fill, it pushes
// out none of theirs and is not kept.
func TestATextAnswerNeverPushesOutARunningLoop(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	echo, table := &f.window.echo, f.window.cfg.Requests
	perShare := table.CallerShareBytes() / int64(len(half[0].Bytes)+1)
	a, caller := inference.Subject{Account: "a", Program: "/apps/a"}, listen.PairedCaller("a")
	fillSeals(echo, a, caller, "running", perShare, false)
	echo.remember(a, caller, "m", sealChain{}, turnDigest([]wire.ChatInputPart{{Kind: wire.PartKindText, Text: "answer"}}), half, true)
	for i := range perShare {
		if !carries(echo, a, fmt.Sprintf("running %d", i)) {
			t.Fatalf("running loop %d lost its thought to a text answer's", i)
		}
	}
	if sealsHeldBy(echo, caller) != perShare*int64(sealSize(half)) {
		t.Fatalf("the caller holds %d seal bytes", sealsHeldBy(echo, caller))
	}
}

// A new program's loop keeps its thought in a table that other programs'
// finished loops' seals fill: its seal pushes theirs out, though its requests are too
// small to take room.
func TestANewLoopPushesOutFinishedOnes(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	echo, table := &f.window.echo, f.window.cfg.Requests
	perShare := table.CallerShareBytes() / int64(len(half[0].Bytes)+1)
	a, b, c := inference.Subject{Account: "a", Program: "/apps/a"}, inference.Subject{Account: "a", Program: "/apps/b"}, inference.Subject{Account: "a", Program: "/apps/c"}
	fillSeals(echo, a, listen.PairedCaller("a"), "a", perShare, true)
	fillSeals(echo, b, listen.PairedCaller("b"), "b", perShare, true)
	keepLook(echo, c, listen.PairedCaller("c"), "first", half)
	keepLook(echo, c, listen.PairedCaller("c"), "second", half)
	if !carries(echo, c, "first") || !carries(echo, c, "second") {
		t.Error("the new loop's steps lost their thought to finished loops' seals")
	}
}
