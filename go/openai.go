package inference

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// openAI speaks OpenAI chat completions with server-sent events, the wire of
// OpenRouter, OpenAI, Groq, Mistral, LiteLLM and every local runtime's /v1.
type openAI struct{}

var openAIFeatures = map[string]bool{FeatureTools: true, FeatureJSONSchema: true, FeatureVision: true}

// openAIExtensions are the extension keys this wire maps onto request fields.
var openAIExtensions = map[string]string{"openai/reasoning_effort": "reasoning_effort", "openai/user": "user"}

// samplingExtensions are the OA-standard sampling extensions this wire maps
// onto request fields (architect rulings 2026-11-22 review, ruling 4). Each
// value is a JSON number; seed is an integer.
var samplingExtensions = map[string]string{"sampling/top_p": "top_p", "sampling/seed": "seed",
	"sampling/frequency_penalty": "frequency_penalty", "sampling/presence_penalty": "presence_penalty"}

// samplingValue is value as the JSON number key's field takes, or false when
// it is no such number.
func samplingValue(key, value string) (json.Number, bool) {
	var n json.Number
	if json.Unmarshal([]byte(value), &n) != nil || strings.TrimSpace(value) != value {
		return "", false
	}
	if key == "sampling/seed" {
		if _, err := n.Int64(); err != nil {
			return "", false
		}
	} else if _, err := n.Float64(); err != nil {
		return "", false
	}
	return n, true
}

func (openAI) unsupported(req wire.Request) string {
	known := map[string]bool{}
	for k := range openAIExtensions {
		known[k] = true
	}
	for k := range samplingExtensions {
		known[k] = true
	}
	return unsupportedBy(req, openAIFeatures, known)
}

func openAIBody(model string, req wire.Request, images map[string][]byte) map[string]any {
	var messages []map[string]any
	for _, m := range req.Messages {
		var text []string
		var pieces chat3TextPieces
		var content []map[string]any
		var calls []map[string]any
		for _, part := range m.Parts {
			switch part.Kind {
			case wire.PartKindText:
				if part.Digest != "" {
					pieces = append(pieces, chat3StoredText(part.Digest))
				} else {
					text = append(text, part.Text)
					pieces = append(pieces, part.Text)
				}
				content = append(content, openAIContentBlock(part, images))
			case wire.PartKindImage:
				content = append(content, openAIContentBlock(part, images))
			case wire.PartKindToolCall:
				calls = append(calls, openAIToolCall(part))
			case wire.PartKindToolResult:
				messages = append(messages, openAIToolMessage(part))
			}
		}
		if m.Role == wire.RoleTool {
			continue
		}
		var bodyContent any = strings.Join(text, "")
		switch {
		case len(content) == len(pieces) && len(pieces) != len(text):
			// Text that is partly stored is written as one string, the
			// same bytes its inline spelling gives.
			bodyContent = pieces
		case len(content) != len(text):
			bodyContent = content
		}
		out := map[string]any{"role": m.Role.String(), "content": bodyContent}
		if len(calls) > 0 {
			out["tool_calls"] = calls
			if len(content) == 0 {
				out["content"] = nil
			}
		}
		if len(content) > 0 || len(calls) > 0 {
			messages = append(messages, out)
		}
	}
	body := map[string]any{"model": model, "messages": messages, "stream": true,
		"stream_options": map[string]any{"include_usage": true}}
	if len(req.Tools) > 0 {
		var tools []map[string]any
		for _, t := range req.Tools {
			tools = append(tools, map[string]any{"type": "function", "function": map[string]any{
				"name": t.Name, "description": t.Description, "parameters": json.RawMessage(t.Parameters)}})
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
			body["stop"] = o.Stop
		}
		if o.JSONSchema != "" {
			body["response_format"] = map[string]any{"type": "json_schema",
				"json_schema": map[string]any{"name": "reply", "schema": json.RawMessage(o.JSONSchema)}}
		}
	}
	for key, value := range req.Extensions {
		if field, ok := openAIExtensions[key]; ok {
			body[field] = value
		}
		if field, ok := samplingExtensions[key]; ok {
			if n, ok := samplingValue(key, value); ok {
				body[field] = n
			}
		}
	}
	return body
}

// openAIContentBlock is a text or picture part as one block of a message's
// content list.
func openAIContentBlock(part wire.Part, images map[string][]byte) map[string]any {
	if part.Kind == wire.PartKindImage {
		return map[string]any{"type": "image_url", "image_url": map[string]any{
			"url": dataURL{mediaType: part.MediaType, data: images[part.Digest], digest: part.Digest}}}
	}
	var text any = part.Text
	if part.Digest != "" {
		text = chat3StoredText(part.Digest)
	}
	return map[string]any{"type": "text", "text": text}
}

// openAIToolCall is a tool call part as one entry of tool_calls.
func openAIToolCall(part wire.Part) map[string]any {
	var arguments any = part.Arguments
	if part.Digest != "" {
		arguments = chat3StoredText(part.Digest)
	}
	return map[string]any{"id": part.CallID, "type": "function",
		"function": map[string]any{"name": part.Name, "arguments": arguments}}
}

// openAIToolMessage is a tool result part as its own tool message.
func openAIToolMessage(part wire.Part) map[string]any {
	var result any = part.Text
	if part.Digest != "" {
		result = chat3StoredText(part.Digest)
	}
	return map[string]any{"role": "tool", "tool_call_id": part.CallID, "content": result}
}

type openAIChunk struct {
	Timings json.RawMessage `json:"timings"`
	Error   json.RawMessage `json:"error"`
	Choices []struct {
		Delta struct {
			Content *string `json:"content"`
			// ReasoningContent (DeepSeek, llama-server) and Reasoning
			// (OpenRouter, vLLM) carry the trace, never answer text.
			ReasoningContent *string `json:"reasoning_content"`
			Reasoning        *string `json:"reasoning"`
			ToolCalls        []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *openAIUsage `json:"usage"`
}

type openAIUsage struct {
	Input         *int64      `json:"prompt_tokens"`
	Output        *int64      `json:"completion_tokens"`
	CacheRead     *int64      `json:"prompt_cache_hit_tokens"`
	Cost          json.Number `json:"cost"`
	PromptDetails *struct {
		Cached *int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	OutputDetails *struct {
		Reasoning *int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

func (u *openAIUsage) cachedInput() *int64 {
	if u.PromptDetails != nil && u.PromptDetails.Cached != nil {
		return u.PromptDetails.Cached
	}
	return u.CacheRead
}

func openAIStop(reason string) wire.StopReason {
	switch reason {
	case "stop":
		return wire.StopReasonEnd
	case "length":
		return wire.StopReasonMaxOutput
	case "tool_calls", "function_call":
		return wire.StopReasonToolCalls
	case "content_filter":
		return wire.StopReasonContentFilter
	}
	return wire.StopReasonOther
}

func (openAI) run(ctx context.Context, client *http.Client, host *router.Host, model string, req wire.Request, images map[string][]byte, headers map[string]string, s *stream) wire.Reply {
	body := openAIBody(model, req, images)
	subject := s.caller()
	held := echoes.begin(body, subject, host.Name, model)
	var remembered []string
	var trace string
	defer func() {
		idle := DefaultResumeIdle
		if s != nil && s.resumeIdle > 0 {
			idle = s.resumeIdle
		}
		echoes.finish(held, subject, host.Name, model, remembered, trace, idle)
	}()
	resp, refused := post(ctx, client, host.ChatURL(), body, headers, chatHistory(ctx, req))
	if refused != nil {
		return *refused
	}
	defer resp.Body.Close()
	reply := wire.Reply{Outcome: wire.ReplyOutcomeCompleted, StopReason: wire.StopReasonNoStop}
	next := int64(0)
	textIndex := int64(-1)
	calls := map[int]int64{}
	done, malformed := false, false
	var upstreamError, overflow bool
	var window, input int64
	var reasoning reasoningText
	var callIDs []string
	err := events(resp.Body, func(_, data string) bool {
		if data == "[DONE]" {
			done = true
			return false
		}
		var chunk openAIChunk
		dec := json.NewDecoder(strings.NewReader(data))
		dec.UseNumber()
		if dec.Decode(&chunk) != nil {
			malformed = true
			return false
		}
		s.engine(parseEngineTimings(chunk.Timings))
		if len(chunk.Error) > 0 && string(chunk.Error) != "null" {
			upstreamError = true
			window, input, overflow = contextOverflow([]byte(data))
			return false
		}
		for _, choice := range chunk.Choices {
			reasoning.addChunk(choice.Delta.ReasoningContent, choice.Delta.Reasoning)
			if choice.Delta.ReasoningContent != nil && *choice.Delta.ReasoningContent != "" || choice.Delta.Reasoning != nil && *choice.Delta.Reasoning != "" {
				s.token()
			}
			if c := choice.Delta.Content; c != nil && *c != "" {
				if textIndex < 0 {
					textIndex, next = next, next+1
				}
				s.part(textIndex, wire.Part{Kind: wire.PartKindText, Text: *c})
			}
			for _, call := range choice.Delta.ToolCalls {
				index, seen := calls[call.Index]
				part := wire.Part{Kind: wire.PartKindToolCall, Arguments: call.Function.Arguments}
				if !seen {
					index, next = next, next+1
					calls[call.Index] = index
					part.CallID, part.Name = call.ID, call.Function.Name
					callIDs = append(callIDs, call.ID)
				}
				s.part(index, part)
			}
			if choice.FinishReason != nil && *choice.FinishReason != "" {
				reply.StopReason = openAIStop(*choice.FinishReason)
			}
		}
		if u := chunk.Usage; u != nil {
			if u.Input != nil {
				reply.Usage.Input = *u.Input
			}
			if u.Output != nil {
				reply.Usage.Output = *u.Output
			}
			if cached := u.cachedInput(); cached != nil {
				reply.Usage.Cached = *cached
				s.op.openAICacheRead = cached
			}
			if m, ok := micros(u.Cost); ok {
				reply.Cost = &wire.Cost{Micros: m, Currency: "USD"}
			}
			s.usage(reply.Usage)
		}
		return true
	})
	switch {
	case malformed:
		return failed(wire.ReplyOutcomeUnavailable, "upstream:malformed")
	case upstreamError:
		failedReply := failed(wire.ReplyOutcomeUnavailable, "upstream:error")
		if overflow {
			failedReply = overflowed(window, input)
		}
		failedReply.Usage, failedReply.Cost = reply.Usage, reply.Cost
		return failedReply
	case err != nil || (!done && reply.StopReason == wire.StopReasonNoStop):
		broken := streamBroken(ctx, err)
		broken.Usage, broken.Cost = reply.Usage, reply.Cost
		return broken
	}
	if reply.StopReason == wire.StopReasonNoStop {
		reply.StopReason = wire.StopReasonEnd
	}
	if len(calls) > 0 {
		remembered, trace = callIDs, reasoning.whole()
	}
	if reasoning.seen && textIndex < 0 && len(calls) == 0 {
		only := failed(wire.ReplyOutcomeRefused, ReasonReasoningOnly)
		only.StopReason, only.Usage, only.Cost = reply.StopReason, reply.Usage, reply.Cost
		// Nothing reached the caller yet: the trace is never a part. The
		// second attempt's reply, failed or not, is the reply.
		if again, ok := withoutReasoning(host, req); ok {
			answer := openAI{}.run(ctx, client, host, model, again, images, headers, s)
			answer.Usage, answer.Cost = addUsage(reply.Usage, answer.Usage), addCost(reply.Cost, answer.Cost)
			return answer
		}
		return only
	}
	return reply
}

// dataURL is a picture as a data: URL. The streaming encoder writes its base64
// as it goes; encoding/json spells the same string.
//
// A picture the body reads as it writes has no data, only its digest.
type dataURL struct {
	mediaType string
	data      []byte
	digest    string
}

func (u dataURL) MarshalJSON() ([]byte, error) {
	var out bytes.Buffer
	w := bufio.NewWriter(&out)
	u.writeJSON(w)
	err := w.Flush()
	return out.Bytes(), err
}

// writeJSON writes the URL as a JSON string. A media type is a MIME type from
// content sniffing, which needs no escape beyond the ordinary.
func (u dataURL) writeJSON(out *bufio.Writer) {
	out.WriteByte('"')
	writeJSONStringBody(out, "data:"+u.mediaType+";base64,")
	encoder := base64.NewEncoder(base64.StdEncoding, out)
	//unchecked: a bufio.Writer keeps its first error for the caller's Flush
	encoder.Write(u.data)
	//unchecked: as above
	encoder.Close()
	out.WriteByte('"')
}
