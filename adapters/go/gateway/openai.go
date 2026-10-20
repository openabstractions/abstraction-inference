package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/openabstractions/abstraction-facade/go-core/jsonstream"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// oaiModeled names the chat completions fields the window carries to chat@3.
var oaiModeled = map[string]bool{
	"model": true, "messages": true, "tools": true, "tool_choice": true, "parallel_tool_calls": true,
	"max_tokens": true, "max_completion_tokens": true, "temperature": true, "stop": true,
	"top_p": true, "seed": true, "frequency_penalty": true, "presence_penalty": true,
	"logprobs": true, "top_logprobs": true, "stream": true, "stream_options": true,
	"response_format": true, "n": true, "reasoning_effort": true, "prompt_cache_key": true,
}

// oaiBookkeeping are client bookkeeping fields the window accepts, ignores
// and names in one log line (rulings 2026-11-22, 0.9.0 polish tickets).
var oaiBookkeeping = map[string]bool{"user": true, "metadata": true, "store": true}

// oaiReasonFields names the client field behind a provider's unsupported
// reason word.
var oaiReasonFields = map[string]string{
	"feature:tool-choice":                    "tool_choice",
	"feature:strict-tools":                   "tools[].function.strict",
	"feature:parallel-tools":                 "parallel_tool_calls",
	"feature:" + inference.FeatureTools:      "tools",
	"feature:" + inference.FeatureJSONSchema: "response_format",
	"feature:" + inference.FeatureVision:     "image content",
	"extension:sampling/top_p":               "top_p",
	"extension:sampling/seed":                "seed",
	"extension:sampling/frequency_penalty":   "frequency_penalty",
	"extension:sampling/presence_penalty":    "presence_penalty",
	"extension:openai/reasoning_effort":      "reasoning_effort",
}

type oaiRequest struct {
	Model               string          `json:"model"`
	Messages            []oaiMessage    `json:"messages"`
	Tools               []oaiTool       `json:"tools"`
	ToolChoice          json.RawMessage `json:"tool_choice"`
	ParallelToolCalls   *bool           `json:"parallel_tool_calls"`
	MaxTokens           int64           `json:"max_tokens"`
	MaxCompletionTokens int64           `json:"max_completion_tokens"`
	Temperature         *float64        `json:"temperature"`
	TopP                json.RawMessage `json:"top_p"`
	Seed                json.RawMessage `json:"seed"`
	FrequencyPenalty    json.RawMessage `json:"frequency_penalty"`
	PresencePenalty     json.RawMessage `json:"presence_penalty"`
	Logprobs            *bool           `json:"logprobs"`
	TopLogprobs         *int64          `json:"top_logprobs"`
	Stop                json.RawMessage `json:"stop"`
	Stream              bool            `json:"stream"`
	StreamOptions       *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	ResponseFormat *struct {
		Type       string `json:"type"`
		JSONSchema *struct {
			Schema json.RawMessage `json:"schema"`
		} `json:"json_schema"`
	} `json:"response_format"`
	N               *int64  `json:"n"`
	ReasoningEffort *string `json:"reasoning_effort"`
	PromptCacheKey  string  `json:"prompt_cache_key"`
}

type oaiMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	ToolCalls  []oaiToolCall   `json:"tool_calls"`
	ToolCallID string          `json:"tool_call_id"`
}

type oaiToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type oaiTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
		Strict      *bool           `json:"strict"`
	} `json:"function"`
}

// oaiContent reads OpenAI content: a string, null, or an array of text and
// image_url parts. An image_url's data URL becomes an image part naming the
// digest of its bytes, which images collects for the store.
func oaiContent(raw json.RawMessage, images *inlineImages) ([]wire.ChatInputPart, error) {
	if !present(raw) {
		return nil, nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []wire.ChatInputPart{{Kind: wire.PartKindText, Text: s}}, nil
	}
	var parts []struct {
		Type     string          `json:"type"`
		Text     string          `json:"text"`
		ImageURL json.RawMessage `json:"image_url"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return nil, errors.New("content is neither a string nor an array of parts")
	}
	var out []wire.ChatInputPart
	for _, p := range parts {
		switch p.Type {
		case "text":
			out = append(out, wire.ChatInputPart{Kind: wire.PartKindText, Text: p.Text})
		case "image_url":
			part, err := oaiImage(p.ImageURL, images)
			if err != nil {
				return nil, err
			}
			out = append(out, part)
		case "input_image", "image":
			return nil, unsupported(p.Type + " content")
		case "input_audio", "file":
			return nil, unsupported(p.Type + " content")
		default:
			return nil, fmt.Errorf("content part type %q", p.Type)
		}
	}
	return out, nil
}

// oaiImage reads an image_url: an object with a url and an optional detail,
// or the url alone. The model sees the whole image, which is detail auto and
// high; detail low is refused.
func oaiImage(raw json.RawMessage, images *inlineImages) (wire.ChatInputPart, error) {
	var image struct {
		URL    string `json:"url"`
		Detail string `json:"detail"`
	}
	if json.Unmarshal(raw, &image.URL) != nil {
		if err := json.Unmarshal(raw, &image); err != nil {
			return wire.ChatInputPart{}, errors.New("image_url is neither an object nor a URL")
		}
	}
	switch image.Detail {
	case "", "auto", "high":
	default:
		return wire.ChatInputPart{}, unsupported(fmt.Sprintf("image_url.detail %q", image.Detail))
	}
	return images.dataURL("image_url", image.URL)
}

// partTexts is the text of parts, refusing an image where the role takes
// text only.
func partTexts(parts []wire.ChatInputPart, role string) ([]string, error) {
	var texts []string
	for _, p := range parts {
		if p.Kind == wire.PartKindImage {
			return nil, unsupported("image content in a " + role + " message")
		}
		texts = append(texts, p.Text)
	}
	return texts, nil
}

// oaiToolChoice reads tool_choice. "none" withholds the tools from the
// model; every other choice travels as chat@3's tool choice, which the
// provider serves or refuses for the chosen model.
func oaiToolChoice(raw json.RawMessage) (choice *wire.ChatToolChoice, withhold bool, err error) {
	if !present(raw) {
		return nil, false, nil
	}
	var word string
	if json.Unmarshal(raw, &word) == nil {
		switch word {
		case "auto":
			return &wire.ChatToolChoice{Kind: wire.ChatToolChoiceKindAuto}, false, nil
		case "none":
			return nil, true, nil
		case "required":
			return &wire.ChatToolChoice{Kind: wire.ChatToolChoiceKindRequired}, false, nil
		}
		return nil, false, unsupported(fmt.Sprintf("tool_choice %q", word))
	}
	var named struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	}
	if json.Unmarshal(raw, &named) != nil || named.Type != "function" || named.Function.Name == "" {
		return nil, false, unsupported("tool_choice")
	}
	return &wire.ChatToolChoice{Kind: wire.ChatToolChoiceKindNamed, Name: named.Function.Name}, false, nil
}

// fromOpenAI translates a chat completions request into chat@3, with the
// images its user messages carry. Every field it reads reaches the provider;
// a field it cannot carry is unsupported.
func fromOpenAI(in oaiRequest) (wire.RequestV4, []inlineImage, error) {
	var images inlineImages
	req, err := fromOpenAIInto(in, &images)
	return req, images.list, err
}

func fromOpenAIInto(in oaiRequest, images *inlineImages) (wire.RequestV4, error) {
	req := wire.RequestV4{Target: wire.ChatTarget{Model: in.Model}}
	c := &req.Content
	if err := oaiHead(in); err != nil {
		return req, err
	}
	for _, m := range in.Messages {
		out, err := oaiMessageInto(m, images)
		if err != nil {
			return req, err
		}
		c.Messages = append(c.Messages, out...)
	}
	return req, oaiTail(in, &req)
}

// oaiHead refuses the request fields checked ahead of its messages.
func oaiHead(in oaiRequest) error {
	if in.N != nil && *in.N != 1 {
		return unsupported("n other than 1")
	}
	if in.Logprobs != nil && *in.Logprobs {
		return unsupported("logprobs")
	}
	if in.TopLogprobs != nil && *in.TopLogprobs != 0 {
		return unsupported("top_logprobs")
	}
	return nil
}

// oaiMessageInto is one chat completions message as chat@3 messages.
func oaiMessageInto(m oaiMessage, images *inlineImages) ([]wire.ChatMessage, error) {
	var out []wire.ChatMessage
	content, err := oaiContent(m.Content, images)
	if err != nil {
		return nil, err
	}
	if m.Role == "user" {
		if len(content) == 0 {
			content = textParts(nil)
		}
		out = append(out, wire.ChatMessage{Role: wire.RoleUser, Parts: content})
		return out, nil
	}
	texts, err := partTexts(content, m.Role)
	if err != nil {
		return nil, err
	}
	switch m.Role {
	case "system", "developer":
		out = append(out, wire.ChatMessage{Role: wire.RoleSystem, Parts: textParts(texts)})
	case "assistant":
		// A reasoning trace the client returns is not history: the
		// service echoes the server's own.
		var parts []wire.ChatInputPart
		for _, t := range texts {
			parts = append(parts, wire.ChatInputPart{Kind: wire.PartKindText, Text: t})
		}
		for _, call := range m.ToolCalls {
			parts = append(parts, wire.ChatInputPart{Kind: wire.PartKindToolCall, CallID: call.ID, Name: call.Function.Name, Arguments: call.Function.Arguments})
		}
		if len(parts) == 0 {
			parts = textParts(nil)
		}
		out = append(out, wire.ChatMessage{Role: wire.RoleAssistant, Parts: parts})
	case "tool":
		out = append(out, wire.ChatMessage{Role: wire.RoleTool, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolResult, CallID: m.ToolCallID, Text: strings.Join(texts, "")}}})
	default:
		return nil, fmt.Errorf("message role %q", m.Role)
	}
	return out, nil
}

// oaiTail reads the request fields after its messages into req.
func oaiTail(in oaiRequest, req *wire.RequestV4) error {
	c := &req.Content
	choice, withhold, err := oaiToolChoice(in.ToolChoice)
	if err != nil {
		return err
	}
	if !withhold {
		for _, t := range in.Tools {
			if t.Type != "function" {
				return unsupported(fmt.Sprintf("tool type %q", t.Type))
			}
			params := string(t.Function.Parameters)
			if !present(t.Function.Parameters) {
				params = `{"type":"object","properties":{}}`
			}
			c.Tools = append(c.Tools, wire.ChatTool{Name: t.Function.Name, Description: t.Function.Description, Parameters: params, Strict: t.Function.Strict})
		}
		if choice != nil {
			options(c).ToolChoice = choice
		}
		if in.ParallelToolCalls != nil {
			options(c).ParallelTools = in.ParallelToolCalls
		}
	}
	if in.MaxCompletionTokens > 0 {
		options(c).MaxOutput = in.MaxCompletionTokens
	} else if in.MaxTokens != 0 {
		options(c).MaxOutput = in.MaxTokens
	}
	if in.Temperature != nil {
		options(c).Temperature = milli(*in.Temperature)
	}
	if present(in.Stop) {
		var one string
		var many []string
		if json.Unmarshal(in.Stop, &one) == nil {
			many = []string{one}
		} else if err := json.Unmarshal(in.Stop, &many); err != nil {
			return errors.New("stop is neither a string nor an array of strings")
		}
		if len(many) > 0 {
			options(c).Stop = many
		}
	}
	if f := in.ResponseFormat; f != nil {
		switch f.Type {
		case "", "text":
		case "json_object":
			// JSON mode is the schema every JSON object meets.
			options(c).JSONSchema = `{"type":"object"}`
		case "json_schema":
			if f.JSONSchema == nil || !present(f.JSONSchema.Schema) {
				return errors.New("response_format json_schema without a schema")
			}
			options(c).JSONSchema = string(f.JSONSchema.Schema)
		default:
			return unsupported(fmt.Sprintf("response_format %q", f.Type))
		}
	}
	if e := in.ReasoningEffort; e != nil && *e != "" {
		if level := wire.ChatReasoningLevel(*e); level.Known() {
			options(c).Reasoning = &wire.ChatReasoningV4{Level: level}
		} else {
			// A host's own word travels as its native extension, required:
			// a model that does not take it refuses the request (INF-Q11).
			c.Extensions = map[string]string{"openai/reasoning_effort": *e}
			c.RequiredExtensions = []string{"openai/reasoning_effort"}
		}
	}
	for _, s := range []struct {
		field   string
		raw     json.RawMessage
		integer bool
	}{{"top_p", in.TopP, false}, {"seed", in.Seed, true}, {"frequency_penalty", in.FrequencyPenalty, false}, {"presence_penalty", in.PresencePenalty, false}} {
		if err := sampling(c, s.field, s.raw, s.integer); err != nil {
			return err
		}
	}
	// prompt_cache_key is the client's cache affinity label: chat@3's
	// conversation. A key chat@3 cannot carry keeps the account and program
	// partition without affinity.
	if key := in.PromptCacheKey; key != "" && len(key) <= 128 && utf8.ValidString(key) && !strings.ContainsFunc(key, func(r rune) bool { return r < ' ' || r == 0x7f }) {
		req.Conversation = key
	}
	return nil
}

func openAIFinish(reason *wire.FinishReason) string {
	if reason == nil {
		return "stop"
	}
	switch *reason {
	case wire.FinishReasonLength, wire.FinishReasonContextWindow:
		return "length"
	case wire.FinishReasonToolCalls:
		return "tool_calls"
	case wire.FinishReasonContentFilter, wire.FinishReasonModelRefusal:
		return "content_filter"
	}
	return "stop"
}

func openAIUsage(u wire.ChatUsage) map[string]any {
	in, out := usageCount(u.Input), usageCount(u.Output)
	usage := map[string]any{"prompt_tokens": in, "completion_tokens": out, "total_tokens": in + out}
	if cached := usageCount(u.CacheRead); cached > 0 {
		usage["prompt_tokens_details"] = map[string]any{"cached_tokens": cached}
	}
	if u.Reasoning != nil {
		usage["completion_tokens_details"] = map[string]any{"reasoning_tokens": *u.Reasoning}
	}
	return usage
}

// badRequest answers a request the window cannot translate. An unsupported
// field is recorded and answered as the provider's unsupported refusal.
func (w *Window) badRequest(rw http.ResponseWriter, b Bound, model string, err error) {
	w.requestRefusal(b, model, err).write(rw)
}

// requestRefusal records and returns the answer to a request the window
// cannot translate (badRequest).
func (w *Window) requestRefusal(b Bound, model string, err error) refusal {
	var unsupportedField errUnsupported
	outcome, reason := wire.ChatStartOutcomeInvalid.String(), "window:"+err.Error()
	if errors.As(err, &unsupportedField) {
		outcome, reason = wire.ChatStartOutcomeUnsupported.String(), unsupportedField.Error()
	}
	subject := b.Subject()
	w.record(inference.Record{ChatVersion: 3, Rung: b.Rung(), Account: subject.Account, Program: subject.Program, Model: model, Outcome: outcome, Reason: reason})
	answer := refusalOf(outcome, reason)
	if unsupportedField.fields != nil {
		answer.message = unsupportedField.message()
	}
	return answer
}

func (w *Window) writeOpenAIServiceError(rw http.ResponseWriter, code wire.ServiceErrorCode) {
	word := string(code)
	status, known := ipcE2HTTPStatus(word)
	if !known {
		w.report(errors.New("gateway: unrecognized native chat service error"))
		word = string(wire.ServiceErrorCodeInternal)
		status = ipcE2InternalHTTPStatus
	}
	writeError(rw, status, word, "the inference provider did not complete the request")
}

// oaiDialect is how a chat completions body's messages are read as they
// arrive.
var oaiDialect = chatDialect{
	echo: true,
	picture: func(p []jsonstream.Step) pictureForm {
		if pathIs(p, "content", 0, "image_url") || pathIs(p, "content", 0, "image_url", "url") {
			return pictureURL
		}
		return notPicture
	},
	messages: "messages",
	text: func(p []jsonstream.Step) bool {
		return pathIs(p, "content") || pathIs(p, "content", 0, "text") || pathIs(p, "tool_calls", 0, "function", "arguments")
	},
	decode: func(raw json.RawMessage) (any, error) {
		var in oaiRequest
		err := json.Unmarshal(wrapMessage(raw), &in)
		if err != nil || len(in.Messages) != 1 {
			return nil, err
		}
		return in.Messages[0], nil
	},
	convert: func(c *chatRead, m any) ([]wire.ChatMessage, error) {
		return oaiMessageInto(m.(oaiMessage), &c.images)
	},
}

func (w *Window) openAIChat(rw http.ResponseWriter, r *http.Request, b Bound, grant Grant) {
	c, ok := w.readChat(rw, r, b, oaiDialect)
	if !ok {
		return
	}
	defer c.release()
	if c.notObject != nil {
		writeError(rw, http.StatusBadRequest, "invalid", "the request body is not a JSON object: "+c.notObject.Error())
		return
	}
	var in oaiRequest
	if err := c.decode(&in); err != nil {
		writeError(rw, http.StatusBadRequest, "invalid", "the request body is not a chat completions request: "+err.Error())
		return
	}
	kept, unknown := topFields(c.fields, oaiModeled, oaiBookkeeping)
	if len(unknown) > 0 {
		w.badRequest(rw, b, in.Model, unsupported(unknown...))
		return
	}
	var req wire.RequestV4
	var images []inlineImage
	var err error
	if c.staging() {
		if err := oaiHead(in); err != nil {
			w.badRequest(rw, b, in.Model, err)
			return
		}
		if c.answerStaged(in.Model, oaiReasonFields) {
			return
		}
		req = wire.RequestV4{Target: wire.ChatTarget{Model: in.Model}}
		if err = oaiTail(in, &req); err == nil {
			if req, err = c.finish(nil, req); err != nil {
				c.fail(nil, err)
				c.answerStaged(in.Model, oaiReasonFields)
				return
			}
		}
	} else {
		req, images, err = fromOpenAI(in)
	}
	if err != nil {
		w.badRequest(rw, b, in.Model, err)
		return
	}
	logBookkeeping("chat completions", b, in.Model, kept)
	seals := c.seals
	if seals == nil {
		seals = &chatSeals{}
	}
	admission, stored := w.startChat(r, b, grant, req, images, seals)
	if !w.answerAdmission(rw, b, in.Model, admission, stored, oaiReasonFields) {
		return
	}
	id := "chatcmpl-" + admission.Request
	created := time.Now().Unix()
	if !in.Stream {
		reply, code, ok := w.foldOpenAIChat(r, b, in.Model, admission.Request)
		if !ok {
			return
		}
		if reply.Result.Outcome != wire.ChatResultOutcomeCompleted {
			if code != "" {
				w.writeOpenAIServiceError(rw, code)
			} else {
				resultRefusal(&reply.Result).write(rw)
			}
			return
		}
		message := map[string]any{"role": "assistant", "content": nil}
		var text, reasoning, refused strings.Builder
		var calls []map[string]any
		for _, part := range reply.Blocks {
			switch part.Kind {
			case wire.ChatPartKindText:
				//unchecked: strings.Builder.WriteString never returns a non-nil error
				text.WriteString(part.Text)
			case wire.ChatPartKindReasoning, wire.ChatPartKindReasoningSummary:
				//unchecked: strings.Builder.WriteString never returns a non-nil error
				reasoning.WriteString(part.Text)
			case wire.ChatPartKindModelRefusal:
				//unchecked: strings.Builder.WriteString never returns a non-nil error
				refused.WriteString(part.Text)
			case wire.ChatPartKindToolCall:
				calls = append(calls, map[string]any{"id": part.CallID, "type": "function", "function": map[string]any{"name": part.Name, "arguments": part.Arguments}})
			}
		}
		if text.Len() > 0 || (len(calls) == 0 && refused.Len() == 0) {
			message["content"] = text.String()
		}
		if reasoning.Len() > 0 {
			message["reasoning_content"] = reasoning.String()
		}
		if refused.Len() > 0 {
			message["refusal"] = refused.String()
		}
		if len(calls) > 0 {
			message["tool_calls"] = calls
		}
		rw.Header().Set("Content-Type", "application/json")
		//unchecked: terminal write of the response; headers and status are already committed and this package has no logger to report a write failure to (matches writeError and the other Encode calls in this package)
		json.NewEncoder(rw).Encode(map[string]any{"id": id, "object": "chat.completion", "created": created, "model": admission.Model,
			"choices": []any{map[string]any{"index": 0, "message": message, "finish_reason": openAIFinish(reply.Result.FinishReason)}},
			"usage":   openAIUsage(reply.Result.Usage)})
		return
	}
	stall := streamStall(r, admission)
	rw.Header().Set("Content-Type", "text/event-stream")
	rw.Header().Set("Cache-Control", "no-cache")
	rw.WriteHeader(http.StatusOK)
	stream := newStreamWriter(w, rw, stall, admission.Request)
	defer stream.done()
	write := stream.frame
	send := func(v any) bool {
		raw, err := json.Marshal(v)
		if err != nil {
			return false
		}
		return write("data: " + string(raw) + "\n\n")
	}
	chunk := func(delta map[string]any, finish any) map[string]any {
		return map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": admission.Model,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
	}
	if !send(chunk(map[string]any{"role": "assistant", "content": ""}, nil)) {
		w.cfg.Chat.CancelV3(r.Context(), b.Subject(), admission.Request)
		return
	}
	// Load progress travels as SSE comments, which every parser skips. Until
	// the first output it is repeated after each silent wait, so a client
	// that times out on a silent read keeps the request (INF-W12).
	progress, answered := "", false
	toolIndex := map[int64]int{}
	end, ok := w.observeChat(r, b, in.Model, admission.Request, streamWaitMS, 0, func(e wire.ChatEvent) bool {
		switch {
		case e.Kind == wire.ChatEventKindProgress && e.Progress != nil:
			progress = ": " + progressLine(e.Progress) + "\n\n"
			return write(progress)
		case e.Kind != wire.ChatEventKindPart || e.Part == nil:
			return true
		}
		answered = true
		p := e.Part
		switch p.Kind {
		case wire.ChatPartKindText:
			if p.Text == "" {
				return true
			}
			return send(chunk(map[string]any{"content": p.Text}, nil))
		case wire.ChatPartKindReasoning, wire.ChatPartKindReasoningSummary:
			if p.Text == "" {
				return true
			}
			return send(chunk(map[string]any{"reasoning_content": p.Text}, nil))
		case wire.ChatPartKindModelRefusal:
			if p.Text == "" {
				return true
			}
			return send(chunk(map[string]any{"refusal": p.Text}, nil))
		case wire.ChatPartKindToolCall:
			index, seen := toolIndex[p.Block]
			call := map[string]any{"function": map[string]any{"arguments": p.Arguments}}
			if !seen {
				index = len(toolIndex)
				toolIndex[p.Block] = index
				call["id"], call["type"] = p.CallID, "function"
				call["function"].(map[string]any)["name"] = p.Name
			} else if p.Arguments == "" {
				return true
			}
			call["index"] = index
			return send(chunk(map[string]any{"tool_calls": []any{call}}, nil))
		}
		return true
	}, func() bool {
		if answered || progress == "" {
			return true
		}
		return write(progress)
	})
	if !ok {
		return
	}
	if end.Outcome != wire.ChatResultOutcomeCompleted {
		send(resultRefusal(end).body())
	} else {
		send(chunk(map[string]any{}, openAIFinish(end.FinishReason)))
		if in.StreamOptions != nil && in.StreamOptions.IncludeUsage {
			send(map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": admission.Model, "choices": []any{}, "usage": openAIUsage(end.Usage)})
		}
	}
	write("data: [DONE]\n\n")
}
