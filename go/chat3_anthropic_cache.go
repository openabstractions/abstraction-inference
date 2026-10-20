package inference

import (
	"bytes"
	"encoding/json"
	"strings"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

const anthropicCacheExtension = "anthropic/cache_control"

// Indices name normalized chat@3 messages and parts before the wire adapter
// prepends any opaque assistant replay.
type anthropicCacheControls struct {
	Request  json.RawMessage                 `json:"request,omitempty"`
	Messages map[int]map[int]json.RawMessage `json:"messages,omitempty"`
	Tools    map[int]json.RawMessage         `json:"tools,omitempty"`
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

func (c anthropicCacheControls) valid(content wire.ChatContent) bool {
	if c.Request != nil && !validAnthropicCacheControl(c.Request) {
		return false
	}
	for i, marks := range c.Messages {
		if i < 0 || i >= len(content.Messages) {
			return false
		}
		message := content.Messages[i]
		for j, marker := range marks {
			if j < 0 || j >= len(message.Parts) || !validAnthropicCacheControl(marker) {
				return false
			}
			part := message.Parts[j]
			switch part.Kind {
			case wire.PartKindText:
			case wire.PartKindImage, wire.PartKindToolCall, wire.PartKindToolResult:
				if message.Role == wire.RoleSystem {
					return false
				}
			default:
				return false
			}
		}
	}
	for i, marker := range c.Tools {
		if i < 0 || i >= len(content.Tools) || !validAnthropicCacheControl(marker) {
			return false
		}
	}
	return true
}

func (c anthropicCacheControls) applyBody(body map[string]any, messages []wire.Message) {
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
			block := map[string]any{"type": "text", "text": part.Text}
			if marker := c.Messages[i][j]; marker != nil {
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
