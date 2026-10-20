package chatlists

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// The shared conformance fixture: each stored list re-encodes to the same
// bytes and digest, and each part digest hashes its raw text.
func TestMessageListsConformance(t *testing.T) {
	raw, err := os.ReadFile(privateInput(t, "..", "..", "..", "..", "conformance", "clients", "inference", "message_lists.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Lists []struct{ Encoded, Digest string }
		Parts []struct{ Text, Digest string } `json:"part_digests"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	for i, list := range fixture.Lists {
		var entries []json.RawMessage
		if err := json.Unmarshal([]byte(list.Encoded), &entries); err != nil {
			t.Fatal(err)
		}
		items := make([]item, len(entries))
		for j, e := range entries {
			m, err := wire.DecodeChatMessage(e)
			if err != nil {
				t.Fatalf("list %d message %d: %v", i, j, err)
			}
			items[j] = item{message: *m}
		}
		p, err := listPiece(items)
		if err != nil {
			t.Fatal(err)
		}
		if p.Digest != list.Digest || p.Size != len(list.Encoded) {
			t.Fatalf("list %d: %s of %d bytes, want %s of %d", i, p.Digest, p.Size, list.Digest, len(list.Encoded))
		}
	}
	for _, part := range fixture.Parts {
		if got := digestOf([]byte(part.Text)); got != part.Digest {
			t.Fatalf("part %q: %s, want %s", part.Text, got, part.Digest)
		}
	}
}

// privateInput is a fixture of the private workspace; a published checkout,
// which lacks it, skips the check the private gate runs.
func privateInput(t *testing.T, parts ...string) string {
	t.Helper()
	path := filepath.Join(parts...)
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			t.Skipf("%s is private-workspace input this repository does not publish; the private gate runs this check", filepath.ToSlash(path))
		}
		t.Fatal(err)
	}
	return path
}

// TestCutsMatchTheSharedExample cuts each request of the example the
// JavaScript and C++ cutters share and finds the
// same tool lists, message lists, part digests and inline messages.
func TestCutsMatchTheSharedExample(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "chatlists-cut.json"))
	if err != nil {
		t.Fatal(err)
	}
	var example struct {
		Cases []struct {
			Name     string
			Frame    int
			Request  json.RawMessage
			Generate *struct{ Messages, Tools int }
			Tools    []string `json:"tool_lists"`
			Messages []string `json:"message_lists"`
			Parts    []string `json:"part_digests"`
			Inline   int      `json:"inline_messages"`
		}
	}
	if err := json.Unmarshal(raw, &example); err != nil {
		t.Fatal(err)
	}
	base, err := wire.DecodeRequestV4(example.Cases[0].Request)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range example.Cases {
		t.Run(c.Name, func(t *testing.T) {
			r := base
			if c.Generate == nil {
				if r, err = wire.DecodeRequestV4(c.Request); err != nil {
					t.Fatal(err)
				}
			} else {
				// A system message, then tiny user messages "m<i>" and tools
				// "t<i>" with parameters "{}".
				g := *base
				g.Content.Messages = slices.Clone(base.Content.Messages[:1])
				for i := range c.Generate.Messages {
					g.Content.Messages = append(g.Content.Messages, wire.ChatMessage{Role: wire.RoleUser,
						Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: fmt.Sprintf("m%d", i)}}})
				}
				g.Content.Tools = nil
				for i := range c.Generate.Tools {
					g.Content.Tools = append(g.Content.Tools, wire.ChatTool{Name: fmt.Sprintf("t%d", i), Parameters: "{}"})
				}
				r = &g
			}
			kept := map[string]bool{}
			cutter := NewCutter(c.Frame, func(p Piece) error { kept[p.Digest] = true; return nil })
			for _, m := range r.Content.Messages {
				if err := cutter.Add(m); err != nil {
					t.Fatal(err)
				}
			}
			sent, err := cutter.Finish(nil, *r)
			if err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, m := range sent.Content.Messages {
				for _, p := range m.Parts {
					if p.Digest != "" {
						parts = append(parts, p.Digest)
					}
				}
			}
			listed := map[string]bool{}
			for _, d := range append(slices.Clone(sent.Content.ToolLists), sent.Content.MessageLists...) {
				listed[d] = true
			}
			for d := range kept {
				if !listed[d] && !slices.Contains(parts, d) {
					parts = append(parts, d)
				}
			}
			slices.Sort(parts)
			if !slices.Equal(sent.Content.ToolLists, c.Tools) || !slices.Equal(sent.Content.MessageLists, c.Messages) ||
				!slices.Equal(parts, c.Parts) || len(sent.Content.Messages) != c.Inline {
				t.Fatalf("cut: tools %v, messages %v, parts %v, %d inline\nwant: tools %v, messages %v, parts %v, %d inline",
					sent.Content.ToolLists, sent.Content.MessageLists, parts, len(sent.Content.Messages), c.Tools, c.Messages, c.Parts, c.Inline)
			}
		})
	}
}

// A request whose fixed part, without its messages, is exactly one frame
// cannot travel, and the cut says so.
func TestAFixedPartOfOneFrameCannotTravel(t *testing.T) {
	const frame = 4096
	text := func(s string) wire.ChatMessage {
		return wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: s}}}
	}
	newest := text("newest")
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "chatlists-cut.json"))
	if err != nil {
		t.Fatal(err)
	}
	var example struct{ Cases []struct{ Request json.RawMessage } }
	if err := json.Unmarshal(raw, &example); err != nil {
		t.Fatal(err)
	}
	base, err := wire.DecodeRequestV4(example.Cases[0].Request)
	if err != nil {
		t.Fatal(err)
	}
	base.Content.Tools = nil
	for pad := 0; pad < frame; pad++ {
		r := *base
		r.Content.Extensions = map[string]string{"test/pad": strings.Repeat("p", pad)}
		r.Content.Messages = []wire.ChatMessage{newest}
		size, err := RequestSize(&r)
		if err != nil {
			t.Fatalf("pad %d: %v", pad, err)
		}
		b, _ := messageEncoding(&newest)
		if size-len(b) < frame {
			continue
		}
		if size-len(b) > frame {
			t.Fatalf("no model length gives a fixed part of one frame: %d", size-len(b))
		}
		cutter := NewCutter(frame, func(Piece) error { return nil })
		for _, m := range []wire.ChatMessage{text("a"), text("b"), text("c"), newest} {
			if err := cutter.Add(m); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := cutter.Finish(nil, r); !errors.Is(err, ErrCannotTravel) {
			t.Fatalf("a fixed part of one frame: %v", err)
		}
		return
	}
	t.Fatal("no model length reached one frame")
}
