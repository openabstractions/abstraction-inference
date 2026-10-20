package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// antModeled names the messages fields the window carries to chat@3.
var antModeled = map[string]bool{
	"model": true, "max_tokens": true, "system": true, "messages": true, "tools": true, "tool_choice": true,
	"stop_sequences": true, "temperature": true, "top_p": true, "stream": true, "thinking": true, "cache_control": true,
}

// antBookkeeping is the client bookkeeping field the window accepts, ignores
// and names in one log line.
var antBookkeeping = map[string]bool{"metadata": true}

// antReasonFields names the client field behind a provider's unsupported
// reason word.
var antReasonFields = map[string]string{
	"feature:tool-choice":                "tool_choice",
	"feature:strict-tools":               "tools[].strict",
	"feature:parallel-tools":             "tool_choice.disable_parallel_tool_use",
	"feature:" + inference.FeatureTools:  "tools",
	"feature:" + inference.FeatureVision: "image content",
	"extension:sampling/top_p":           "top_p",
	"extension:anthropic/cache_control":  "cache_control",
}

// antCacheControls travels in the existing required-extension map. Indices
// follow the normalized chat@3 messages and parts.
type antCacheControls struct {
	Request  json.RawMessage                 `json:"request,omitempty"`
	Messages map[int]map[int]json.RawMessage `json:"messages,omitempty"`
	Tools    map[int]json.RawMessage         `json:"tools,omitempty"`
}

func antCacheObject(raw json.RawMessage) bool {
	text := strings.TrimSpace(string(raw))
	return len(text) > 0 && text[0] == '{'
}

func retainAntCache(markers *map[int]json.RawMessage, index int, raw json.RawMessage) error {
	if !present(raw) {
		return nil
	}
	if !antCacheObject(raw) {
		return errors.New("cache_control must be an object")
	}
	if *markers == nil {
		*markers = make(map[int]json.RawMessage)
	}
	(*markers)[index] = raw
	return nil
}

func (c *antCacheControls) retainMessage(index int, markers map[int]json.RawMessage) {
	if len(markers) > 0 {
		if c.Messages == nil {
			c.Messages = make(map[int]map[int]json.RawMessage)
		}
		c.Messages[index] = markers
	}
}

type antRequest struct {
	Model         string          `json:"model"`
	MaxTokens     int64           `json:"max_tokens"`
	System        json.RawMessage `json:"system"`
	Messages      []antMessage    `json:"messages"`
	Tools         []antTool       `json:"tools"`
	ToolChoice    *antToolChoice  `json:"tool_choice"`
	StopSequences []string        `json:"stop_sequences"`
	Temperature   *float64        `json:"temperature"`
	TopP          json.RawMessage `json:"top_p"`
	Stream        bool            `json:"stream"`
	CacheControl  json.RawMessage `json:"cache_control"`
	Thinking      *struct {
		Type         string `json:"type"`
		BudgetTokens int64  `json:"budget_tokens"`
	} `json:"thinking"`
}

type antToolChoice struct {
	Type                   string `json:"type"`
	Name                   string `json:"name"`
	DisableParallelToolUse *bool  `json:"disable_parallel_tool_use"`
}

type antMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type antBlock struct {
	Type         string          `json:"type"`
	Text         string          `json:"text"`
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Input        json.RawMessage `json:"input"`
	ToolUseID    string          `json:"tool_use_id"`
	Content      json.RawMessage `json:"content"`
	Thinking     string          `json:"thinking"`
	Signature    string          `json:"signature"`
	Data         string          `json:"data"`
	Source       *antSource      `json:"source"`
	CacheControl json.RawMessage `json:"cache_control"`
}

// antSource is an image block's source: base64 data with its media type, or
// a URL.
type antSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
	URL       string `json:"url"`
}

// antImage reads an image block's base64 source as an image part. A URL
// source is refused: the window fetches nothing for its caller.
func antImage(b antBlock, images *inlineImages) (wire.ChatInputPart, error) {
	if b.Source == nil {
		return wire.ChatInputPart{}, errors.New("image block without a source")
	}
	switch b.Source.Type {
	case "base64":
		data, err := decodeBase64("image source data", b.Source.Data)
		if err != nil {
			return wire.ChatInputPart{}, err
		}
		return images.part("image source data", data)
	case "url":
		return wire.ChatInputPart{}, unsupported("image with a url source")
	}
	return wire.ChatInputPart{}, unsupported(fmt.Sprintf("image source type %q", b.Source.Type))
}

type antTool struct {
	Name         string          `json:"name"`
	Description  string          `json:"description"`
	InputSchema  json.RawMessage `json:"input_schema"`
	Type         string          `json:"type"`
	Strict       *bool           `json:"strict"`
	CacheControl json.RawMessage `json:"cache_control"`
}

// antBlocks reads Anthropic content: a string or an array of blocks.
func antBlocks(raw json.RawMessage) ([]antBlock, error) {
	if !present(raw) {
		return nil, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []antBlock{{Type: "text", Text: s}}, nil
	}
	var blocks []antBlock
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, errors.New("content is neither a string nor an array of blocks")
	}
	return blocks, nil
}

// antReplay is a returned thinking block as chat@3's opaque replay for the
// Anthropic Messages wire: the block the server signed, which the provider
// sends back to a server of the same wire and omits, audited, elsewhere. A
// thinking block without a signature is public reasoning and no history.
func antReplay(b antBlock, block int64) (wire.ChatReplay, bool) {
	var fields map[string]string
	switch {
	case b.Type == "redacted_thinking" && b.Data != "":
		fields = map[string]string{"type": "redacted_thinking", "data": b.Data}
	case b.Type == "thinking" && b.Signature != "":
		fields = map[string]string{"type": "thinking", "thinking": b.Thinking, "signature": b.Signature}
	default:
		return wire.ChatReplay{}, false
	}
	//unchecked: a map of string keys and values cannot fail JSON encoding
	raw, _ := json.Marshal(fields)
	return wire.ChatReplay{Block: block, Seal: wire.ReasoningSeal{Origin: router.WireAnthropicMessages, Bytes: raw}}, true
}

// fromAnthropic translates a messages request into chat@3, with the images
// its user messages carry. A user message's tool_result blocks become a tool
// message ahead of its text and images.
func fromAnthropic(in antRequest) (wire.RequestV3, []inlineImage, error) {
	var images inlineImages
	req, err := fromAnthropicInto(in, &images)
	return req, images.list, err
}

func fromAnthropicInto(in antRequest, images *inlineImages) (wire.RequestV3, error) {
	req := wire.RequestV3{Target: wire.ChatTarget{Model: in.Model}}
	c := &req.Content
	var cache antCacheControls
	if present(in.CacheControl) {
		if !antCacheObject(in.CacheControl) {
			return req, errors.New("cache_control must be an object")
		}
		cache.Request = in.CacheControl
	}
	system, err := antBlocks(in.System)
	if err != nil {
		return req, fmt.Errorf("system: %w", err)
	}
	if len(system) > 0 {
		var texts []string
		var markers map[int]json.RawMessage
		for _, b := range system {
			if b.Type != "text" {
				return req, fmt.Errorf("system block type %q", b.Type)
			}
			if err := retainAntCache(&markers, len(texts), b.CacheControl); err != nil {
				return req, err
			}
			texts = append(texts, b.Text)
		}
		cache.retainMessage(len(c.Messages), markers)
		c.Messages = append(c.Messages, wire.ChatMessage{Role: wire.RoleSystem, Parts: textParts(texts)})
	}
	for _, m := range in.Messages {
		blocks, err := antBlocks(m.Content)
		if err != nil {
			return req, err
		}
		var parts, results []wire.ChatInputPart
		var replay []wire.ChatReplay
		var markers, resultMarkers map[int]json.RawMessage
		for i, b := range blocks {
			switch b.Type {
			case "text":
				parts = append(parts, wire.ChatInputPart{Kind: wire.PartKindText, Text: b.Text})
			case "tool_use":
				args := "{}"
				if present(b.Input) {
					args = strings.TrimSpace(string(b.Input))
				}
				parts = append(parts, wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: b.ID, Name: b.Name, Arguments: args})
			case "tool_result":
				inner, err := antBlocks(b.Content)
				if err != nil {
					return req, fmt.Errorf("tool_result: %w", err)
				}
				var text strings.Builder
				for _, ib := range inner {
					if ib.Type != "text" {
						return req, unsupported(ib.Type + " content in a tool_result")
					}
					if present(ib.CacheControl) {
						return req, unsupported("tool_result.content[].cache_control")
					}
					//unchecked: strings.Builder.WriteString never returns a non-nil error
					text.WriteString(ib.Text)
				}
				results = append(results, wire.ChatInputPart{Kind: wire.PartKindToolResult, CallID: b.ToolUseID, Text: text.String()})
			case "image":
				if m.Role != "user" {
					return req, unsupported("image content in an " + m.Role + " message")
				}
				part, err := antImage(b, images)
				if err != nil {
					return req, err
				}
				parts = append(parts, part)
			case "document":
				return req, unsupported(b.Type + " content")
			case "thinking", "redacted_thinking":
				if present(b.CacheControl) {
					return req, unsupported(b.Type + ".cache_control")
				}
				if item, ok := antReplay(b, int64(i)); ok {
					replay = append(replay, item)
				}
			default:
				return req, fmt.Errorf("content block type %q", b.Type)
			}
			if b.Type == "tool_result" {
				err = retainAntCache(&resultMarkers, len(results)-1, b.CacheControl)
			} else {
				err = retainAntCache(&markers, len(parts)-1, b.CacheControl)
			}
			if err != nil {
				return req, err
			}
		}
		switch m.Role {
		case "user":
			if len(replay) > 0 {
				return req, errors.New("thinking in a user message")
			}
			if len(results) > 0 {
				cache.retainMessage(len(c.Messages), resultMarkers)
				c.Messages = append(c.Messages, wire.ChatMessage{Role: wire.RoleTool, Parts: results})
			}
			if len(parts) > 0 || len(results) == 0 {
				if len(parts) == 0 {
					parts = textParts(nil)
				}
				cache.retainMessage(len(c.Messages), markers)
				c.Messages = append(c.Messages, wire.ChatMessage{Role: wire.RoleUser, Parts: parts})
			}
		case "assistant":
			if len(results) > 0 {
				return req, errors.New("tool_result in an assistant message")
			}
			if len(parts) == 0 {
				parts = textParts(nil)
			}
			cache.retainMessage(len(c.Messages), markers)
			c.Messages = append(c.Messages, wire.ChatMessage{Role: wire.RoleAssistant, Parts: parts, Reasoning: replay})
		default:
			return req, fmt.Errorf("message role %q", m.Role)
		}
	}
	withhold := false
	if tc := in.ToolChoice; tc != nil {
		var choice *wire.ChatToolChoice
		switch tc.Type {
		case "auto":
			choice = &wire.ChatToolChoice{Kind: wire.ChatToolChoiceKindAuto}
		case "any":
			choice = &wire.ChatToolChoice{Kind: wire.ChatToolChoiceKindRequired}
		case "tool":
			choice = &wire.ChatToolChoice{Kind: wire.ChatToolChoiceKindNamed, Name: tc.Name}
		case "none":
			withhold = true
		default:
			return req, unsupported(fmt.Sprintf("tool_choice type %q", tc.Type))
		}
		if !withhold {
			options(c).ToolChoice = choice
			if tc.DisableParallelToolUse != nil {
				parallel := !*tc.DisableParallelToolUse
				options(c).ParallelTools = &parallel
			}
		}
	}
	if !withhold {
		for _, t := range in.Tools {
			if t.Type != "" && t.Type != "custom" {
				return req, unsupported(fmt.Sprintf("tool type %q", t.Type))
			}
			if err := retainAntCache(&cache.Tools, len(c.Tools), t.CacheControl); err != nil {
				return req, err
			}
			params := string(t.InputSchema)
			if !present(t.InputSchema) {
				params = `{"type":"object","properties":{}}`
			}
			c.Tools = append(c.Tools, wire.ChatTool{Name: t.Name, Description: t.Description, Parameters: params, Strict: t.Strict})
		}
	} else {
		for _, t := range in.Tools {
			if present(t.CacheControl) {
				return req, unsupported("tools[].cache_control with tool_choice none")
			}
		}
	}
	if in.MaxTokens != 0 {
		options(c).MaxOutput = in.MaxTokens
	}
	if len(in.StopSequences) > 0 {
		options(c).Stop = in.StopSequences
	}
	if in.Temperature != nil {
		options(c).Temperature = milli(*in.Temperature)
	}
	if t := in.Thinking; t != nil {
		switch t.Type {
		case "enabled":
			// chat@3 has no word for thinking at the model's own depth;
			// medium is the nearest. A named budget goes on as named where
			// the model takes one.
			reasoning := &wire.ChatReasoning{Effort: wire.ChatReasoningEffortMedium}
			if t.BudgetTokens > 0 {
				budget := t.BudgetTokens
				reasoning.Budget = &budget
			}
			options(c).Reasoning = reasoning
		case "disabled":
			options(c).Reasoning = &wire.ChatReasoning{Effort: wire.ChatReasoningEffortNone}
		default:
			return req, unsupported(fmt.Sprintf("thinking type %q", t.Type))
		}
	}
	if err := sampling(c, "top_p", in.TopP, false); err != nil {
		return req, err
	}
	if cache.Request != nil || len(cache.Messages) > 0 || len(cache.Tools) > 0 {
		value, err := json.Marshal(cache)
		if err != nil {
			return req, err
		}
		if c.Extensions == nil {
			c.Extensions = make(map[string]string)
		}
		const key = "anthropic/cache_control"
		c.Extensions[key] = string(value)
		c.RequiredExtensions = append(c.RequiredExtensions, key)
	}
	return req, nil
}

func anthropicStop(end *wire.ChatResult) string {
	if end.FinishReason == nil {
		return "end_turn"
	}
	switch *end.FinishReason {
	case wire.FinishReasonStop:
		if end.StopSequence != "" {
			return "stop_sequence"
		}
	case wire.FinishReasonLength:
		return "max_tokens"
	case wire.FinishReasonToolCalls:
		return "tool_use"
	case wire.FinishReasonModelRefusal, wire.FinishReasonContentFilter:
		return "refusal"
	case wire.FinishReasonContextWindow:
		return "model_context_window_exceeded"
	case wire.FinishReasonPaused:
		return "pause_turn"
	}
	return "end_turn"
}

func anthropicStopSequence(end *wire.ChatResult) any {
	if end.StopSequence == "" {
		return nil
	}
	return end.StopSequence
}

func anthropicUsage(u wire.ChatUsage) map[string]any {
	cached := usageCount(u.CacheRead)
	usage := map[string]any{"input_tokens": usageCount(u.Input) - cached, "output_tokens": usageCount(u.Output), "cache_read_input_tokens": cached}
	if u.CacheWrite != nil {
		usage["cache_creation_input_tokens"] = *u.CacheWrite
	}
	return usage
}

func toolInput(arguments string) json.RawMessage {
	if strings.TrimSpace(arguments) == "" || !json.Valid([]byte(arguments)) {
		return json.RawMessage("{}")
	}
	return json.RawMessage(arguments)
}

// antSeal reads a reasoning block's seal from a server of the Anthropic
// Messages wire: the signed thinking block's signature, or a redacted
// block's data. A seal of another wire carries nothing this wire shows.
func antSeal(seal *wire.ReasoningSeal) (signature, data string) {
	if seal == nil || seal.Origin != router.WireAnthropicMessages {
		return "", ""
	}
	var block struct {
		Type      string `json:"type"`
		Signature string `json:"signature"`
		Data      string `json:"data"`
	}
	if json.Unmarshal(seal.Bytes, &block) != nil {
		return "", ""
	}
	if block.Type == "redacted_thinking" {
		return "", block.Data
	}
	return block.Signature, ""
}

func (w *Window) anthropicMessages(rw http.ResponseWriter, r *http.Request, b Bound, grant Grant) {
	var body json.RawMessage
	if !w.readBodyWithin(rw, r, b, &body, maxChatBodyBytes) {
		return
	}
	var in antRequest
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		writeError(rw, http.StatusBadRequest, "invalid", "the request body is not a JSON object: "+err.Error())
		return
	}
	if err := json.Unmarshal(body, &in); err != nil {
		writeError(rw, http.StatusBadRequest, "invalid", "the request body is not a messages request: "+err.Error())
		return
	}
	kept, unknown := topFields(fields, antModeled, antBookkeeping)
	if len(unknown) > 0 {
		w.badRequest(rw, b, in.Model, unsupported(unknown...))
		return
	}
	req, images, err := fromAnthropic(in)
	if err != nil {
		w.badRequest(rw, b, in.Model, err)
		return
	}
	logBookkeeping("messages", b, in.Model, kept)
	admission, stored := w.startChat(r, b, grant, req, images)
	if !w.answerAdmission(rw, b, in.Model, admission, stored, antReasonFields) {
		return
	}
	id := "msg_" + admission.Request
	if !in.Stream {
		reply, ok := w.foldChat(r, b, in.Model, admission.Request)
		if !ok {
			return
		}
		if reply.Result.Outcome != wire.ChatResultOutcomeCompleted {
			resultRefusal(&reply.Result).write(rw)
			return
		}
		content := []any{}
		for _, part := range reply.Blocks {
			switch part.Kind {
			case wire.ChatPartKindText, wire.ChatPartKindModelRefusal:
				content = append(content, map[string]any{"type": "text", "text": part.Text})
			case wire.ChatPartKindReasoning, wire.ChatPartKindReasoningSummary:
				signature, data := antSeal(part.Seal)
				if data != "" {
					content = append(content, map[string]any{"type": "redacted_thinking", "data": data})
				} else {
					content = append(content, map[string]any{"type": "thinking", "thinking": part.Text, "signature": signature})
				}
			case wire.ChatPartKindToolCall:
				content = append(content, map[string]any{"type": "tool_use", "id": part.CallID, "name": part.Name, "input": toolInput(part.Arguments)})
			}
		}
		rw.Header().Set("Content-Type", "application/json")
		//unchecked: terminal write of the response; headers and status are already committed and this package has no logger to report a write failure to (matches writeError and the other Encode calls in this package)
		json.NewEncoder(rw).Encode(map[string]any{"id": id, "type": "message", "role": "assistant", "model": admission.Model, "content": content,
			"stop_reason": anthropicStop(&reply.Result), "stop_sequence": anthropicStopSequence(&reply.Result), "usage": anthropicUsage(reply.Result.Usage)})
		return
	}
	stall := streamStall(r, admission)
	rw.Header().Set("Content-Type", "text/event-stream")
	rw.Header().Set("Cache-Control", "no-cache")
	rw.WriteHeader(http.StatusOK)
	stream := newStreamWriter(w, rw, stall, admission.Request)
	defer stream.done()
	send := func(event string, v any) bool {
		raw, err := json.Marshal(v)
		if err != nil {
			return false
		}
		return stream.frame("event: " + event + "\ndata: " + string(raw) + "\n\n")
	}
	if !send("message_start", map[string]any{"type": "message_start", "message": map[string]any{"id": id, "type": "message", "role": "assistant",
		"model": admission.Model, "content": []any{}, "stop_reason": nil, "stop_sequence": nil, "usage": map[string]any{"input_tokens": 0, "output_tokens": 0}}}) {
		w.cfg.Chat.CancelV3(r.Context(), b.Subject(), admission.Request)
		return
	}
	// Anthropic blocks open and close in order; each chat@3 block opens the
	// next content block, and its block end, or the next block's start,
	// closes it.
	blocks := map[int64]int{}
	open, openBlock := -1, int64(-1)
	closeOpen := func() bool {
		if open < 0 {
			return true
		}
		ok := send("content_block_stop", map[string]any{"type": "content_block_stop", "index": open})
		open, openBlock = -1, -1
		return ok
	}
	// Load progress travels as ping events, which every client ignores.
	// Until the first output a ping follows each silent wait, so a client
	// that times out on a silent read keeps the request (INF-W12).
	progressed, answered := false, false
	ping := func() bool { return send("ping", map[string]any{"type": "ping"}) }
	end, ok := w.observeChat(r, b, in.Model, admission.Request, streamWaitMS, 0, func(e wire.ChatEvent) bool {
		switch {
		case e.Kind == wire.ChatEventKindProgress && e.Progress != nil:
			progressed = true
			return ping()
		case e.Kind == wire.ChatEventKindBlockEnd && e.BlockEnd != nil:
			if e.BlockEnd.Block == openBlock {
				return closeOpen()
			}
			return true
		case e.Kind != wire.ChatEventKindPart || e.Part == nil:
			return true
		}
		answered = true
		p := e.Part
		signature, data := antSeal(p.Seal)
		index, seen := blocks[p.Block]
		if !seen {
			if !closeOpen() {
				return false
			}
			index = len(blocks)
			blocks[p.Block] = index
			block := map[string]any{"type": "text", "text": ""}
			switch p.Kind {
			case wire.ChatPartKindToolCall:
				block = map[string]any{"type": "tool_use", "id": p.CallID, "name": p.Name, "input": map[string]any{}}
			case wire.ChatPartKindReasoning, wire.ChatPartKindReasoningSummary:
				block = map[string]any{"type": "thinking", "thinking": ""}
				if data != "" {
					block = map[string]any{"type": "redacted_thinking", "data": data}
				}
			}
			if !send("content_block_start", map[string]any{"type": "content_block_start", "index": index, "content_block": block}) {
				return false
			}
			open, openBlock = index, p.Block
		}
		delta := func(d map[string]any) bool {
			return send("content_block_delta", map[string]any{"type": "content_block_delta", "index": index, "delta": d})
		}
		switch p.Kind {
		case wire.ChatPartKindText, wire.ChatPartKindModelRefusal:
			if p.Text == "" {
				return true
			}
			return delta(map[string]any{"type": "text_delta", "text": p.Text})
		case wire.ChatPartKindReasoning, wire.ChatPartKindReasoningSummary:
			if p.Text != "" && !delta(map[string]any{"type": "thinking_delta", "thinking": p.Text}) {
				return false
			}
			if signature != "" {
				return delta(map[string]any{"type": "signature_delta", "signature": signature})
			}
			return true
		case wire.ChatPartKindToolCall:
			if p.Arguments == "" {
				return true
			}
			return delta(map[string]any{"type": "input_json_delta", "partial_json": p.Arguments})
		}
		return true
	}, func() bool {
		if answered || !progressed {
			return true
		}
		return ping()
	})
	if !ok {
		return
	}
	closeOpen()
	if end.Outcome != wire.ChatResultOutcomeCompleted {
		send("error", resultRefusal(end).body())
		return
	}
	cached := usageCount(end.Usage.CacheRead)
	send("message_delta", map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": anthropicStop(end), "stop_sequence": anthropicStopSequence(end)},
		"usage": map[string]any{"output_tokens": usageCount(end.Usage.Output), "input_tokens": usageCount(end.Usage.Input) - cached, "cache_read_input_tokens": cached}})
	send("message_stop", map[string]any{"type": "message_stop"})
}
