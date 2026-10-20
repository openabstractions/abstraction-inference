package inference

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestAListPastOneFrameReachesTheUpstream starts a chat whose newest message
// alone passes one frame: it is the last stored list and messages is empty.
// Start reads the list in steps, and the upstream body carries every part
// of it after the earlier list's message.
func TestAListPastOneFrameReachesTheUpstream(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireOpenAICompatible, func(c *Config) { c.StoredText = store.open })
	encode := func(m wire.ChatMessage) string {
		return store.put(append(append([]byte{'['}, wire.EncodeChatMessageAt(&m, 1)...), ']'))
	}
	newest := wire.ChatMessage{Role: wire.RoleUser}
	for i := range 3000 {
		newest.Parts = append(newest.Parts, wire.ChatInputPart{Kind: wire.PartKindText, Text: fmt.Sprintf("part-%04d %s", i, strings.Repeat("n", 500))})
	}
	lists := []string{encode(wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "earlier"}}}), encode(newest)}
	client := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, client)
	request.Content.Messages = nil
	request.Content.MessageLists = lists
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("admission %+v %v", a, err)
	}
	select {
	case <-f.provider.visible(caller, a.Request).finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	posts := f.up.posts()
	if len(posts) != 1 {
		t.Fatalf("%d posts, want 1", len(posts))
	}
	body := posts[0].body
	at := strings.Index(body, "earlier")
	for i := range 3000 {
		next := strings.Index(body, fmt.Sprintf("part-%04d ", i))
		if next < at {
			t.Fatalf("part %d is missing or out of order in the upstream body", i)
		}
		at = next
	}
}

// TestAMessagePastTheCallersShareReachesTheUpstream starts a chat whose
// newest message, 4,096 results of 40 KB, passes the caller's share of
// request memory. The body writes it part by part: every part reaches the
// upstream in order, and the runtime's live heap stays below a tenth of the
// message while the upstream reads it.
func TestAMessagePastTheCallersShareReachesTheUpstream(t *testing.T) {
	pastTheShareReachesTheUpstream(t, router.WireOpenAICompatible, "openrouter", wire.RoleUser, nil)
}

// TestASystemMessagePastTheCallersShareReachesAnthropic stores a system
// message of 4,096 texts of 40 KB. Anthropic's body carries it in system,
// written from the list as it is read again: every text arrives in order
// and the live heap stays below a tenth of it.
func TestASystemMessagePastTheCallersShareReachesAnthropic(t *testing.T) {
	pastTheShareReachesTheUpstream(t, router.WireAnthropicMessages, "anthropic", wire.RoleSystem,
		[]wire.ChatMessage{{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "go on"}}}})
}

// pastTheShareReachesTheUpstream stores one message of role past the
// caller's share as the request's only list, ahead of inline, and checks
// that the host on kind reads every part in order while the runtime's live
// heap stays below a tenth of the message.
func pastTheShareReachesTheUpstream(t *testing.T, kind, credential string, role wire.Role, inline []wire.ChatMessage) {
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(3 << 30))
	store := &expiringTextStore{}
	f := setup(t, kind, func(c *Config) {
		c.StoredText = store.open
		// Nobody observes the operation while the host reads 160 MiB; it
		// lives as long as the test may.
		if deadline, ok := t.Deadline(); ok {
			c.Idle = time.Until(deadline)
		}
	})
	const parts = 4096
	// The generated message encoder stops at 64 MiB; the list is joined
	// from its parts' encodings, the form a list past one frame takes.
	list := fmt.Appendf(nil, `[{"role":%q,"parts":[`, role.String())
	filler := strings.Repeat("r", 40<<10)
	for i := range parts {
		if i > 0 {
			list = append(list, ',')
		}
		part := wire.ChatInputPart{Kind: wire.PartKindText, Text: fmt.Sprintf("result-%04d %s", i, filler)}
		list = append(list, wire.EncodeChatInputPartAt(&part, 3)...)
	}
	list = append(list, "]}]"...)
	size := int64(len(list))
	if size <= f.provider.Requests().CallerShareBytes() {
		t.Fatalf("a message of %d bytes is within the caller's share", size)
	}
	digest := store.put(list)
	list = nil

	var found atomic.Int64
	var peak atomic.Uint64
	live := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	f.up.readBody = func(r io.Reader) []byte {
		step := make([]byte, 1<<20)
		var window []byte
		next, read, sampled := 0, int64(0), int64(0)
		for {
			n, err := r.Read(step)
			read += int64(n)
			window = append(window, step[:n]...)
			for next < parts {
				at := bytes.Index(window, fmt.Appendf(nil, "result-%04d ", next))
				if at < 0 {
					break
				}
				window = window[at+1:]
				next++
			}
			if len(window) > 64 {
				window = append(window[:0], window[len(window)-64:]...)
			}
			if read-sampled >= 8<<20 {
				sampled = read
				if h := live(); h > peak.Load() {
					peak.Store(h)
				}
			}
			if err != nil {
				found.Store(int64(next))
				return nil
			}
		}
	}
	base := live()
	client := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, client)
	request.Content.Credential = credential
	request.Content.Messages = inline
	request.Content.MessageLists = []string{digest}
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("admission %+v %v", a, err)
	}
	select {
	case <-f.provider.visible(caller, a.Request).finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if n := len(f.up.posts()); n != 1 {
		t.Fatalf("%d posts, want 1", n)
	}
	if n := found.Load(); n != parts {
		t.Fatalf("the upstream found parts 0 to %d in order, want all %d", n, parts)
	}
	if p := peak.Load(); p == 0 || p > base && p-base > uint64(size/10) {
		t.Fatalf("live heap rose from %d to %d bytes while the upstream read a %d-byte message", base, p, size)
	}
}

// TestAPastFrameMessageWritesTheWholeMessagesBytes encodes messages past one
// frame part by part and compares each body with the one the whole
// message's projection gives, on both wires the hosted router writes.
func TestAPastFrameMessageWritesTheWholeMessagesBytes(t *testing.T) {
	store := &expiringTextStore{}
	// One part stays within a frame; two of them pass it.
	pad := strings.Repeat("p", int(storedListMax)*6/10)
	stored := store.put([]byte("stored <text> \u2028 \"quoted\""))
	arguments := store.put([]byte(`{"path":"` + strings.Repeat("a", 64) + `"}`))
	checked := map[string]checkedPart{arguments: {object: true}}
	picture := []byte{0x89, 'P', 'N', 'G', 1, 2, 3}
	pictureDigest := digestOf(picture)
	images := map[string][]byte{pictureDigest: picture}
	text := func(s string) wire.ChatInputPart { return wire.ChatInputPart{Kind: wire.PartKindText, Text: s} }
	call := func(id, args string) wire.ChatInputPart {
		return wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: id, Name: "read", Arguments: args}
	}
	result := func(id, s string) wire.ChatInputPart {
		return wire.ChatInputPart{Kind: wire.PartKindToolResult, CallID: id, Text: s}
	}
	seal := func(origin string) []wire.ChatReplay {
		sealed := []byte(`"opaque"`)
		if origin == router.WireAnthropicMessages {
			sealed = []byte(`{"type":"thinking","thinking":"t","signature":"s"}`)
		}
		return []wire.ChatReplay{{Block: 0, Seal: wire.ReasoningSeal{Origin: origin, Bytes: sealed}}}
	}
	t.Run("system texts", func(t *testing.T) {
		system := wire.ChatMessage{Role: wire.RoleSystem, Parts: []wire.ChatInputPart{text(pad), text(pad), {Kind: wire.PartKindText, Digest: stored},
			{Kind: wire.PartKindImage, Digest: pictureDigest, MediaType: "image/png"}, text("<last>")}}
		list := append(append([]byte{'['}, wire.EncodeChatMessageAt(&system, 1)...), ']')
		source := &chat3StoredSource{open: store.open}
		textOf := func(out *bufio.Writer, digest string, how storedWrite) error {
			return source.writeText(t.Context(), out, digest, how)
		}
		var got, want bytes.Buffer
		if _, err := chat3EncodeTo(&got, map[string]any{"system": joinedText([]any{"first", chat3StoredSystemList(store.put(list)), "last"})}, textOf); err != nil {
			t.Fatal(err)
		}
		if _, err := chat3EncodeTo(&want, map[string]any{"system": joinedText([]any{"first", pad, pad, chat3StoredText(stored), "<last>", "last"})}, textOf); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("system texts differ: %d and %d bytes", got.Len(), want.Len())
		}
		// As blocks, one per text part, the third text part with its mark.
		mark := json.RawMessage(`{"type":"ephemeral"}`)
		blocks := chat3StoredSystemBlocks{ctx: t.Context(), source: source, digest: store.put(list), marks: map[int]json.RawMessage{2: mark}}
		got.Reset()
		want.Reset()
		if _, err := chat3EncodeTo(&got, map[string]any{"system": []any{blocks, map[string]any{"type": "text", "text": "own"}}}, textOf); err != nil {
			t.Fatal(err)
		}
		expected := []map[string]any{{"type": "text", "text": pad}, {"type": "text", "text": pad},
			{"type": "text", "text": chat3StoredText(stored), "cache_control": mark}, {"type": "text", "text": "<last>"}, {"type": "text", "text": "own"}}
		if _, err := chat3EncodeTo(&want, map[string]any{"system": expected}, textOf); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want.Bytes()) {
			t.Fatalf("system blocks differ: %d and %d bytes", got.Len(), want.Len())
		}
	})
	for _, origin := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages} {
		messages := map[string]wire.ChatMessage{
			"inline text": {Role: wire.RoleUser, Parts: []wire.ChatInputPart{text(pad), text("<b>&\n")}},
			"stored text": {Role: wire.RoleUser, Parts: []wire.ChatInputPart{text(pad), {Kind: wire.PartKindText, Digest: stored}, text("end")}},
			"picture":     {Role: wire.RoleUser, Parts: []wire.ChatInputPart{text(pad), {Kind: wire.PartKindImage, Digest: pictureDigest, MediaType: "image/png"}}},
			"calls":       {Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{call("a", `{"p":"`+pad+`"}`), call("b", "")}},
			"text and calls with a seal": {Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{text(pad), call("a", `{}`)},
				Reasoning: seal(origin)},
			"results":             {Role: wire.RoleTool, Parts: []wire.ChatInputPart{result("a", pad), result("b", "two")}},
			"results then text":   {Role: wire.RoleUser, Parts: []wire.ChatInputPart{text(pad), result("a", pad), text("last")}},
			"results with a seal": {Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{result("a", pad), result("b", "x")}, Reasoning: seal(origin)},
			"system":              {Role: wire.RoleSystem, Parts: []wire.ChatInputPart{text(pad), {Kind: wire.PartKindText, Digest: stored}}},
			"stored arguments":    {Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{text(pad), {Kind: wire.PartKindToolCall, CallID: "a", Name: "read", Digest: arguments}}},
			"stored text beside a picture": {Role: wire.RoleUser, Parts: []wire.ChatInputPart{text(pad), {Kind: wire.PartKindText, Digest: stored},
				{Kind: wire.PartKindImage, Digest: pictureDigest, MediaType: "image/png"}}},
		}
		for name, m := range messages {
			// The first part again takes the list past one frame.
			m.Parts = append([]wire.ChatInputPart{m.Parts[0]}, m.Parts...)
			t.Run(origin+" "+name, func(t *testing.T) {
				list := append(append([]byte{'['}, wire.EncodeChatMessageAt(&m, 1)...), ']')
				if int64(len(list)) <= storedListMax {
					t.Fatalf("the list of %d bytes fits one frame", len(list))
				}
				source := &chat3StoredSource{lists: []string{store.put(list)}, open: store.open, checked: checked}
				textOf := func(out *bufio.Writer, digest string, how storedWrite) error {
					return source.writeText(t.Context(), out, digest, how)
				}
				var audits, wantAudits int
				run := &chat3StoredRun{ctx: t.Context(), source: source, origin: origin, images: images,
					audit: func(chat3ReplayAudit) { audits++ }, project: chat3ProjectMessage}
				var got, want bytes.Buffer
				if _, err := chat3EncodeTo(&got, map[string]any{"messages": run}, textOf); err != nil {
					t.Fatal(err)
				}
				whole := chat3ProjectMessage(origin, 0, chat3LegacyMessage(m), &m, images, func(chat3ReplayAudit) { wantAudits++ })
				if whole == nil {
					// The run writes an empty list as [].
					whole = []map[string]any{}
				}
				if _, err := chat3EncodeTo(&want, map[string]any{"messages": whole}, textOf); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got.Bytes(), want.Bytes()) {
					g, w := got.String(), want.String()
					at := 0
					for at < len(g) && at < len(w) && g[at] == w[at] {
						at++
					}
					t.Fatalf("bodies differ at byte %d of %d and %d:\n got %.200q\nwant %.200q", at, len(g), len(w), g[at:], w[at:])
				}
				if audits != wantAudits {
					t.Fatalf("%d audits, want %d", audits, wantAudits)
				}
			})
		}
		t.Run(origin+" with cache marks", func(t *testing.T) {
			m := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{text(pad), text(pad), {Kind: wire.PartKindText, Digest: stored}, text("end")}}
			cache := anthropicCacheControls{Messages: map[int]map[int]json.RawMessage{0: {1: json.RawMessage(`{"type":"ephemeral"}`), 3: json.RawMessage(`{"type":"ephemeral","ttl":"1h"}`)}}}
			list := append(append([]byte{'['}, wire.EncodeChatMessageAt(&m, 1)...), ']')
			source := &chat3StoredSource{lists: []string{store.put(list)}, open: store.open, checked: checked}
			textOf := func(out *bufio.Writer, digest string, how storedWrite) error {
				return source.writeText(t.Context(), out, digest, how)
			}
			run := &chat3StoredRun{ctx: t.Context(), source: source, origin: origin, images: images, project: chat3ProjectMessage, cache: cache}
			var got, want bytes.Buffer
			if _, err := chat3EncodeTo(&got, map[string]any{"messages": run}, textOf); err != nil {
				t.Fatal(err)
			}
			whole := chat3ProjectReplayed(origin, 0, 0, chat3LegacyMessage(m), &m, images, nil, cache)
			if _, err := chat3EncodeTo(&want, map[string]any{"messages": whole}, textOf); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), want.Bytes()) {
				t.Fatalf("bodies differ: %d and %d bytes", got.Len(), want.Len())
			}
		})
		t.Run(origin+" between other lists", func(t *testing.T) {
			before := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{text("before")}}
			large := wire.ChatMessage{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{text(pad), text(pad), call("a", `{}`)}}
			after := wire.ChatMessage{Role: wire.RoleTool, Parts: []wire.ChatInputPart{result("a", "after")}}
			inline := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{text("inline")}}
			var lists []string
			var whole []map[string]any
			for i, m := range []wire.ChatMessage{before, large, after} {
				lists = append(lists, store.put(append(append([]byte{'['}, wire.EncodeChatMessageAt(&m, 1)...), ']')))
				whole = append(whole, chat3ProjectMessage(origin, i, chat3LegacyMessage(m), &m, images, nil)...)
			}
			own := chat3ProjectMessage(origin, 3, chat3LegacyMessage(inline), &inline, images, nil)
			whole = append(whole, own...)
			source := &chat3StoredSource{lists: lists, open: store.open, checked: checked}
			textOf := func(out *bufio.Writer, digest string, how storedWrite) error {
				return source.writeText(t.Context(), out, digest, how)
			}
			run := &chat3StoredRun{ctx: t.Context(), source: source, origin: origin, images: images, project: chat3ProjectMessage, inline: own}
			var got, want bytes.Buffer
			if _, err := chat3EncodeTo(&got, map[string]any{"messages": run}, textOf); err != nil {
				t.Fatal(err)
			}
			if _, err := chat3EncodeTo(&want, map[string]any{"messages": whole}, textOf); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), want.Bytes()) {
				t.Fatalf("bodies differ: %d and %d bytes", got.Len(), want.Len())
			}
		})
	}
}
