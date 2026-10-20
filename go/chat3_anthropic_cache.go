package inference

import (
	"bytes"
	"encoding/json"
	"log"
	"maps"
	"slices"
	"strings"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

const anthropicCacheExtension = "anthropic/cache_control"

// Indices name normalized chat@3 messages and parts before the wire adapter
// prepends any opaque assistant replay. A message's index is its place in
// travel order: the messages of each listed list first, in list order, then
// the inline ones.
type anthropicCacheControls struct {
	Request  json.RawMessage                 `json:"request,omitempty"`
	Messages map[int]map[int]json.RawMessage `json:"messages,omitempty"`
	Tools    map[int]json.RawMessage         `json:"tools,omitempty"`
	// marked is the message indices with marks, in order, once travel ran.
	marked []int
}

// maxCacheControlsWeight bounds the decoded cache marks of one request.
const maxCacheControlsWeight = 1 << 20

func readAnthropicCacheControls(raw string) (anthropicCacheControls, bool) {
	var controls anthropicCacheControls
	if len(raw) > maxCacheControlsWeight || RequestWeight([]byte(raw)) > maxCacheControlsWeight {
		return controls, false
	}
	if !validAnthropicCacheControl(json.RawMessage(raw)) || !json.Valid([]byte(raw)) {
		return controls, false
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(&controls)
	return controls, err == nil
}

func validAnthropicCacheControl(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && raw[0] == '{'
}

// valid checks the marks of a request. A request with message lists names
// messages it reads only at Start: its message marks are checked there, once
// the lists are counted (travel).
func (c anthropicCacheControls) valid(content wire.ChatContentV4) bool {
	if c.Request != nil && !validAnthropicCacheControl(c.Request) {
		return false
	}
	for i, marks := range c.Messages {
		if len(content.MessageLists) > 0 {
			for j, marker := range marks {
				if i < 0 || j < 0 || !validAnthropicCacheControl(marker) {
					return false
				}
			}
			continue
		}
		if i < 0 || i >= len(content.Messages) || !markedParts(content.Messages[i].Role, partKinds(content.Messages[i].Parts, func(p wire.ChatInputPart) wire.PartKind { return p.Kind }), marks) {
			return false
		}
	}
	for i, marker := range c.Tools {
		// Listed tools are counted at Start (travel).
		if i < 0 || i >= len(content.Tools) && len(content.ToolLists) == 0 || !validAnthropicCacheControl(marker) {
			return false
		}
	}
	return true
}

// markedParts reports whether every mark names a part that takes one.
func markedParts(role wire.Role, kinds []wire.PartKind, marks map[int]json.RawMessage) bool {
	for j, marker := range marks {
		if j < 0 || j >= len(kinds) || !validAnthropicCacheControl(marker) {
			return false
		}
		switch kinds[j] {
		case wire.PartKindText:
		case wire.PartKindImage, wire.PartKindToolCall, wire.PartKindToolResult:
			if role == wire.RoleSystem {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func partKinds[P any](parts []P, kind func(P) wire.PartKind) []wire.PartKind {
	kinds := make([]wire.PartKind, len(parts))
	for j, p := range parts {
		kinds[j] = kind(p)
	}
	return kinds
}

// travel is c with its message marks checked against the request as it
// travels: listed messages listed, then inline. A mark on an inline part
// that takes none, or on a message past the last, is dropped with one log
// line. A mark on a listed message applies where its part takes one.
func (c anthropicCacheControls) travel(listed int, inline []wire.Message, tools int) anthropicCacheControls {
	if past := c.toolsPast(tools); past > 0 {
		log.Printf("inference: %s marks on %d tools past the last of %d; dropped", anthropicCacheExtension, past, tools)
	}
	if listed == 0 || len(c.Messages) == 0 {
		c.marked = slices.Sorted(maps.Keys(c.Messages))
		return c
	}
	kept := make(map[int]map[int]json.RawMessage, len(c.Messages))
	dropped := 0
	for i, marks := range c.Messages {
		switch at := i - listed; {
		case at >= len(inline):
		case at >= 0 && !markedParts(inline[at].Role, partKinds(inline[at].Parts, func(p wire.Part) wire.PartKind { return p.Kind }), marks):
		default:
			kept[i] = marks
			continue
		}
		dropped++
	}
	if dropped > 0 {
		log.Printf("inference: %s marks on %d of %d messages name no message part that takes one; dropped", anthropicCacheExtension, dropped, listed+len(inline))
	}
	c.Messages = kept
	c.marked = slices.Sorted(maps.Keys(kept))
	return c
}

// toolsPast drops the tool marks past the request's tools and counts them.
func (c *anthropicCacheControls) toolsPast(tools int) int {
	past := 0
	for i := range c.Tools {
		if i >= tools {
			past++
		}
	}
	if past > 0 {
		kept := make(map[int]json.RawMessage, len(c.Tools)-past)
		for i, marker := range c.Tools {
			if i < tools {
				kept[i] = marker
			}
		}
		c.Tools = kept
	}
	return past
}

// marksIn reports a message mark among the messages from up to to.
func (c anthropicCacheControls) marksIn(from, to int) bool {
	i, _ := slices.BinarySearch(c.marked, from)
	return i < len(c.marked) && c.marked[i] < to
}

// applyBody puts c's marks into body. listed is how many listed messages
// come ahead of messages, the inline ones.
func (c anthropicCacheControls) applyBody(body map[string]any, messages []wire.Message, listed int) {
	if c.Request != nil {
		body["cache_control"] = c.Request
	}
	if tools, ok := body["tools"].([]any); ok {
		for i, item := range tools {
			if tool, ok := item.(map[string]any); ok {
				if marker := c.Tools[i]; marker != nil {
					tool["cache_control"] = marker
				}
			}
		}
	}
	var system []map[string]any
	cachedSystem := false
	for i, message := range messages {
		if message.Role != wire.RoleSystem {
			continue
		}
		for j, part := range message.Parts {
			if part.Kind != wire.PartKindText {
				continue
			}
			var text any = part.Text
			if part.Digest != "" {
				text = chat3StoredText(part.Digest)
			}
			block := map[string]any{"type": "text", "text": text}
			if marker := c.Messages[listed+i][j]; marker != nil {
				block["cache_control"] = marker
				cachedSystem = true
			}
			system = append(system, block)
		}
	}
	if cachedSystem {
		body["system"] = system
	}
}

func (c anthropicCacheControls) applyMessage(i int, projected []map[string]any) {
	if len(projected) == 1 {
		if blocks, ok := projected[0]["content"].([]map[string]any); ok {
			for j, block := range blocks {
				if marker := c.Messages[i][j]; marker != nil {
					block["cache_control"] = marker
				}
			}
		}
	}
}
