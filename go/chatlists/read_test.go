package chatlists

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// TestAListCarriesWhatAnInlineMessageCarries reads a chat back from a stored
// list, whole and as one message past a frame handed on in pieces, and finds
// every field of every message, part and reasoning replay as the inline
// messages hold it.
func TestAListCarriesWhatAnInlineMessageCarries(t *testing.T) {
	digest := "sha256:" + strings.Repeat("ab", 32)
	call := func(i int) wire.ChatInputPart {
		return wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: fmt.Sprintf("call-%d", i), Name: "bash", Arguments: fmt.Sprintf(`{"n":%d,"pad":"%s"}`, i, strings.Repeat("a", 200))}
	}
	assistant := wire.ChatMessage{Role: wire.RoleAssistant,
		Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "quote \" back \\ é \u2028"}, call(0), {Kind: wire.PartKindText, Digest: digest}},
		Reasoning: []wire.ChatReplay{{Block: 0, Seal: wire.ReasoningSeal{Origin: "anthropic", Bytes: []byte{0, 1, 2, 255}}},
			{Block: 3, Seal: wire.ReasoningSeal{Origin: "openai", Bytes: bytes.Repeat([]byte{7}, 300)}}}}
	for i := 1; i < 600; i++ {
		assistant.Parts = append(assistant.Parts, call(i))
	}
	chat := []wire.ChatMessage{
		{Role: wire.RoleSystem, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "You are a helper."}}},
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "look"}, {Kind: wire.PartKindImage, Digest: digest, MediaType: "image/png"}}},
		assistant,
		{Role: wire.RoleTool, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolResult, CallID: "call-0", Text: "ok"}}},
	}
	list := func(messages []wire.ChatMessage) ([]byte, string) {
		b := []byte{'['}
		for i := range messages {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, wire.EncodeChatMessageAt(&messages[i], 1)...)
		}
		b = append(b, ']')
		sum := sha256.Sum256(b)
		return b, "sha256:" + hex.EncodeToString(sum[:])
	}
	read := func(t *testing.T, b []byte, d string, frame int) (got []wire.ChatMessage, pieces int) {
		t.Helper()
		var m *wire.ChatMessage
		err := ReadMessages(bytes.NewReader(b), d, frame, func(piece *wire.ChatMessage, more bool) error {
			pieces++
			if m == nil {
				m = &wire.ChatMessage{Role: piece.Role}
			}
			m.Parts = append(m.Parts, piece.Parts...)
			m.Reasoning = append(m.Reasoning, piece.Reasoning...)
			if !more {
				got, m = append(got, *m), nil
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got, pieces
	}
	t.Run("whole list", func(t *testing.T) {
		b, d := list(chat)
		got, _ := read(t, b, d, 1<<20)
		if !reflect.DeepEqual(got, chat) {
			t.Fatalf("read back\n%+v\nwant\n%+v", got, chat)
		}
	})
	t.Run("one message past a frame, in pieces", func(t *testing.T) {
		b, d := list(chat[2:3])
		got, pieces := read(t, b, d, 4096)
		if pieces < 2 {
			t.Fatalf("%d pieces, want the message handed on in pieces", pieces)
		}
		if !reflect.DeepEqual(got, chat[2:3]) {
			t.Fatalf("read back\n%+v\nwant\n%+v", got, chat[2:3])
		}
	})
	t.Run("two messages past a frame", func(t *testing.T) {
		b, d := list(chat[1:3])
		if err := ReadMessages(bytes.NewReader(b), d, 4096, func(*wire.ChatMessage, bool) error { return nil }); err != ErrNotTheList {
			t.Fatalf("a list past one frame of two messages: %v, want ErrNotTheList", err)
		}
	})
}
