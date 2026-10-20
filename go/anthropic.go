package inference

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// anthropic speaks Anthropic messages with server-sent events.
type anthropic struct{}

var anthropicFeatures = map[string]bool{FeatureTools: true, FeatureVision: true}

// anthropicDefaultMaxOutput is sent only when a request leaves max_output
// unset and the model reports no output limit, because the messages wire
// requires max_tokens.
const anthropicDefaultMaxOutput = 4096

func (anthropic) unsupported(req wire.Request) string {
	return unsupportedBy(req, anthropicFeatures, map[string]bool{})
}

func anthropicBody(model string, req wire.Request, images map[string][]byte) map[string]any {
	var system []any
	var messages []map[string]any
	for _, m := range req.Messages {
		var blocks []map[string]any
		for _, part := range m.Parts {
			if part.Kind == wire.PartKindText && m.Role == wire.RoleSystem {
				var text any = part.Text
				if part.Digest != "" {
					text = chat3StoredText(part.Digest)
				}
				system = append(system, text)
				continue
			}
			if block := anthropicBlock(part, images); block != nil {
				blocks = append(blocks, block)
			}
		}
		if m.Role == wire.RoleSystem || len(blocks) == 0 {
			continue
		}
		role := "user"
		if m.Role == wire.RoleAssistant {
			role = "assistant"
		}
		messages = append(messages, map[string]any{"role": role, "content": blocks})
	}
	body := map[string]any{"model": model, "messages": messages, "stream": true, "max_tokens": anthropicDefaultMaxOutput}
	if len(system) > 0 {
		body["system"] = joinedText(system)
	}
	if len(req.Tools) > 0 {
		var tools []map[string]any
		for _, t := range req.Tools {
			tools = append(tools, map[string]any{"name": t.Name, "description": t.Description, "input_schema": json.RawMessage(t.Parameters)})
		}
		body["tools"] = tools
	}
	if o := req.Options; o != nil {
		if o.MaxOutput > 0 {
			body["max_tokens"] = o.MaxOutput
		}
		if o.Temperature != nil {
			body["temperature"] = temperature(o.Temperature)
		}
		if len(o.Stop) > 0 {
			body["stop_sequences"] = o.Stop
		}
	}
	return body
}

// anthropicBlock is one part of a user or assistant message as a content
// block; nil for a kind the wire does not carry.
func anthropicBlock(part wire.Part, images map[string][]byte) map[string]any {
	switch part.Kind {
	case wire.PartKindText:
		var text any = part.Text
		if part.Digest != "" {
			text = chat3StoredText(part.Digest)
		}
		return map[string]any{"type": "text", "text": text}
	case wire.PartKindImage:
		return map[string]any{"type": "image", "source": map[string]any{
			"type": "base64", "media_type": part.MediaType, "data": base64Data{data: images[part.Digest], digest: part.Digest}}}
	case wire.PartKindToolCall:
		input := part.Arguments
		if input == "" {
			input = "{}"
		}
		var arguments any = json.RawMessage(input)
		if part.Digest != "" {
			arguments = chat3StoredJSON(part.Digest)
		}
		return map[string]any{"type": "tool_use", "id": part.CallID, "name": part.Name, "input": arguments}
	case wire.PartKindToolResult:
		var result any = part.Text
		if part.Digest != "" {
			result = chat3StoredText(part.Digest)
		}
		return map[string]any{"type": "tool_result", "tool_use_id": part.CallID, "content": result}
	}
	return nil
}

type anthropicEvent struct {
	Type    string `json:"type"`
	Index   int    `json:"index"`
	Message struct {
		Usage anthropicUsage `json:"usage"`
	} `json:"message"`
	ContentBlock struct {
		Type     string `json:"type"`
		ID       string `json:"id"`
		Name     string `json:"name"`
		Thinking string `json:"thinking"`
	} `json:"content_block"`
	Delta struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		Thinking    string `json:"thinking"`
		PartialJSON string `json:"partial_json"`
		StopReason  string `json:"stop_reason"`
	} `json:"delta"`
	Usage anthropicUsage `json:"usage"`
}

type anthropicUsage struct {
	InputTokens          int64 `json:"input_tokens"`
	OutputTokens         int64 `json:"output_tokens"`
	CacheReadInputTokens int64 `json:"cache_read_input_tokens"`
}

func anthropicStop(reason string) wire.StopReason {
	switch reason {
	case "end_turn":
		return wire.StopReasonEnd
	case "max_tokens":
		return wire.StopReasonMaxOutput
	case "stop_sequence":
		return wire.StopReasonStopSequence
	case "tool_use":
		return wire.StopReasonToolCalls
	case "refusal":
		return wire.StopReasonContentFilter
	}
	return wire.StopReasonOther
}

func (anthropic) run(ctx context.Context, client *http.Client, host *router.Host, model string, req wire.Request, images map[string][]byte, headers map[string]string, s *stream) wire.Reply {
	with := map[string]string{"anthropic-version": router.AnthropicVersion}
	for k, v := range headers {
		with[k] = v
	}
	resp, refused := post(ctx, client, host.ChatURL(), anthropicBody(model, req, images), with, chatHistory(ctx, req))
	clear(with)
	if refused != nil {
		return *refused
	}
	defer resp.Body.Close()
	reply := wire.Reply{Outcome: wire.ReplyOutcomeCompleted, StopReason: wire.StopReasonNoStop}
	blocks := map[int]int64{}
	next := int64(0)
	stopped, malformed := false, false
	var upstreamError string
	var overflow bool
	var window, input int64
	// thinking, text and called track INF-Q8: a reply whose only output was
	// a thinking block is a typed refusal, never an empty completion.
	thinking, text, called := false, false, false
	err := events(resp.Body, func(event, data string) bool {
		var e anthropicEvent
		if json.Unmarshal([]byte(data), &e) != nil {
			malformed = true
			return false
		}
		switch e.Type {
		case "message_start":
			reply.Usage.Input = e.Message.Usage.InputTokens + e.Message.Usage.CacheReadInputTokens
			reply.Usage.Cached = e.Message.Usage.CacheReadInputTokens
			reply.Usage.Output = e.Message.Usage.OutputTokens
		case "content_block_start":
			part := wire.Part{}
			switch e.ContentBlock.Type {
			case "text":
				part.Kind = wire.PartKindText
			case "tool_use":
				part = wire.Part{Kind: wire.PartKindToolCall, CallID: e.ContentBlock.ID, Name: e.ContentBlock.Name}
				called = true
			case "thinking", "redacted_thinking":
				thinking = true
				if e.ContentBlock.Thinking != "" {
					s.token()
				}
				return true
			default:
				return true
			}
			blocks[e.Index], next = next, next+1
			if part.Kind == wire.PartKindToolCall {
				s.part(blocks[e.Index], part)
			}
		case "content_block_delta":
			if e.Delta.Type == "thinking_delta" && e.Delta.Thinking != "" {
				s.token()
			}
			index, ok := blocks[e.Index]
			if !ok {
				return true
			}
			switch e.Delta.Type {
			case "text_delta":
				text = text || e.Delta.Text != ""
				s.part(index, wire.Part{Kind: wire.PartKindText, Text: e.Delta.Text})
			case "input_json_delta":
				s.part(index, wire.Part{Kind: wire.PartKindToolCall, Arguments: e.Delta.PartialJSON})
			}
		case "message_delta":
			if e.Delta.StopReason != "" {
				reply.StopReason = anthropicStop(e.Delta.StopReason)
			}
			if e.Usage.OutputTokens > 0 {
				reply.Usage.Output = e.Usage.OutputTokens
			}
			s.usage(reply.Usage)
		case "message_stop":
			stopped = true
			return false
		case "error":
			upstreamError = "upstream:error"
			window, input, overflow = contextOverflow([]byte(data))
			return false
		}
		return true
	})
	switch {
	case malformed:
		return failed(wire.ReplyOutcomeUnavailable, "upstream:malformed")
	case upstreamError != "":
		r := failed(wire.ReplyOutcomeUnavailable, upstreamError)
		if overflow {
			r = overflowed(window, input)
		}
		r.Usage = reply.Usage
		return r
	case err != nil || !stopped:
		broken := streamBroken(ctx, err)
		broken.Usage = reply.Usage
		return broken
	}
	if reply.StopReason == wire.StopReasonNoStop {
		reply.StopReason = wire.StopReasonEnd
	}
	if thinking && !text && !called {
		only := failed(wire.ReplyOutcomeRefused, ReasonReasoningOnly)
		only.StopReason, only.Usage = reply.StopReason, reply.Usage
		return only
	}
	return reply
}

// joinedText is texts joined by blank lines: one string when every text is
// inline, else pieces the streaming encoder joins from storage.
func joinedText(texts []any) any {
	var joined chat3TextPieces
	inline := true
	for i, text := range texts {
		if i > 0 {
			joined = append(joined, "\n\n")
		}
		switch text := text.(type) {
		case string:
			joined = append(joined, text)
		case chat3TextPieces:
			inline = false
			joined = append(joined, text...)
		default:
			inline = false
			joined = append(joined, text)
		}
	}
	if !inline {
		return joined
	}
	parts := make([]string, len(texts))
	for i, text := range texts {
		parts[i] = text.(string)
	}
	return strings.Join(parts, "\n\n")
}

// base64Data is a picture's bytes as a base64 JSON string. A picture the body
// reads as it writes has no data, only its digest.
type base64Data struct {
	data   []byte
	digest string
}

func (d base64Data) MarshalJSON() ([]byte, error) {
	return json.Marshal(base64.StdEncoding.EncodeToString(d.data))
}
