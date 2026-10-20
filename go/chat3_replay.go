package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"unicode/utf8"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// chat3ReplayAudit reports a whole omitted replay block. It carries no opaque
// bytes or displayed reasoning text.
type chat3ReplayAudit struct {
	Message int
	Block   int64
	Reason  wire.SealOmission
}

type chat3ReplayContextKey struct{}
type chat3ReplayInput struct {
	messages []wire.ChatMessage
	audit    func(chat3ReplayAudit)
}

// withChat3Replay carries the original chat@3 history alongside its legacy
// projection until the selected upstream request is encoded. The caller owns
// admission and keeps messages immutable for the request lifetime.
func withChat3Replay(ctx context.Context, messages []wire.ChatMessage, audit func(chat3ReplayAudit)) context.Context {
	return context.WithValue(ctx, chat3ReplayContextKey{}, chat3ReplayInput{messages: messages, audit: audit})
}

func chat3ReplayOmission(seal wire.ReasoningSeal, origin string) *wire.SealOmission {
	reason := wire.SealOmissionIncompatibleOrigin
	if seal.Origin != origin {
		return &reason
	}
	if len(seal.Bytes) > chat3SealBytes || len(seal.Origin) > 256 {
		reason = wire.SealOmissionEncodedSize
		return &reason
	}
	// The string wire cannot carry invalid UTF-8 byte for byte. Anthropic
	// replay is already a complete JSON block produced by the seal owner.
	if !utf8.Valid(seal.Bytes) {
		return &reason
	}
	if origin == router.WireAnthropicMessages {
		var block struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(seal.Bytes, &block) != nil || block.Type != "thinking" && block.Type != "redacted_thinking" {
			return &reason
		}
	}
	return nil
}

// chat3ApplyReplay follows the request projection's message order. Providers
// receive only opaque seals; public reasoning text never enters this path.
func chat3ApplyReplay(ctx context.Context, origin string, req wire.Request, body map[string]any, images map[string][]byte, cache anthropicCacheControls) {
	input, ok := ctx.Value(chat3ReplayContextKey{}).(chat3ReplayInput)
	if !ok && len(cache.Messages) == 0 {
		return
	}
	var messages []map[string]any
	for i, message := range req.Messages {
		one := req
		one.Messages = []wire.Message{message}
		var projected []map[string]any
		if origin == router.WireOpenAICompatible {
			projected, _ = openAIBody("", one, images)["messages"].([]map[string]any)
		} else {
			projected, _ = anthropicBody("", one, images)["messages"].([]map[string]any)
			cache.applyMessage(i, projected)
		}
		if i >= len(input.messages) || len(input.messages[i].Reasoning) == 0 {
			messages = append(messages, projected...)
			continue
		}
		var replay []wire.ChatReplay
		for _, item := range input.messages[i].Reasoning {
			why := chat3ReplayOmission(item.Seal, origin)
			if message.Role != wire.RoleAssistant || input.messages[i].Role != wire.RoleAssistant {
				reason := wire.SealOmissionIncompatibleOrigin
				why = &reason
			}
			if why != nil {
				if input.audit != nil {
					input.audit(chat3ReplayAudit{Message: i, Block: item.Block, Reason: *why})
				}
				continue
			}
			replay = append(replay, item)
		}
		if len(replay) == 0 {
			messages = append(messages, projected...)
			continue
		}
		if len(projected) == 0 {
			projected = []map[string]any{{"role": "assistant", "content": nil}}
		}
		assistant := projected[len(projected)-1]
		if origin == router.WireOpenAICompatible {
			// OpenAI has one reasoning field per assistant message. Adjacent
			// opaque blocks retain their upstream order in that field.
			var raw []byte
			for _, item := range replay {
				raw = append(raw, item.Seal.Bytes...)
			}
			if len(raw) > chat3SealBytes {
				for _, item := range replay {
					if input.audit != nil {
						input.audit(chat3ReplayAudit{Message: i, Block: item.Block, Reason: wire.SealOmissionEncodedSize})
					}
				}
			} else {
				assistant["reasoning_content"] = string(raw)
			}
		} else {
			blocks := make([]any, 0, len(replay))
			for _, item := range replay {
				blocks = append(blocks, chat3ReplayRaw(item.Seal.Bytes))
			}
			if content, ok := assistant["content"].([]map[string]any); ok {
				for _, block := range content {
					blocks = append(blocks, block)
				}
			}
			assistant["content"] = blocks
		}
		messages = append(messages, projected...)
	}
	body["messages"] = messages
}

// chat3ReplayRaw is already validated JSON. Its lexical bytes belong to the
// originating provider, including escapes and whitespace.
type chat3ReplayRaw []byte

// chat3ReplayEncoding writes v as encoding/json does, map keys in order, except
// that an opaque replay block keeps its bytes: encoding/json compacts
// RawMessage. A long string is encoded in steps into a buffer sized for the
// whole body, so a large chat is held once. opaque reports a replay block.
func chat3ReplayEncoding(v any) (encoded []byte, opaque bool, err error) {
	var out bytes.Buffer
	out.Grow(chat3EncodedSize(v))
	var write func(any) error
	list := func(n int, item func(int) any) error {
		out.WriteByte('[')
		for i := range n {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := write(item(i)); err != nil {
				return err
			}
		}
		out.WriteByte(']')
		return nil
	}
	write = func(v any) error {
		switch value := v.(type) {
		case chat3ReplayRaw:
			opaque = true
			out.Write(value)
		case map[string]any:
			if value == nil {
				out.WriteString("null")
				return nil
			}
			out.WriteByte('{')
			for i, k := range slices.Sorted(maps.Keys(value)) {
				if i > 0 {
					out.WriteByte(',')
				}
				key, _ := json.Marshal(k)
				out.Write(key)
				out.WriteByte(':')
				if err := write(value[k]); err != nil {
					return err
				}
			}
			out.WriteByte('}')
		case []map[string]any:
			if value == nil {
				out.WriteString("null")
				return nil
			}
			return list(len(value), func(i int) any { return value[i] })
		case []any:
			if value == nil {
				out.WriteString("null")
				return nil
			}
			return list(len(value), func(i int) any { return value[i] })
		case string:
			return writeJSONString(&out, value)
		default:
			encoded, err := json.Marshal(v)
			if err != nil {
				return err
			}
			out.Write(encoded)
		}
		return nil
	}
	err = write(v)
	return out.Bytes(), opaque, err
}

// encodeStep is the most of one string encoded at a time.
const encodeStep = 64 << 10

func writeJSONString(out *bytes.Buffer, text string) error {
	out.WriteByte('"')
	for len(text) > 0 {
		n := min(len(text), encodeStep)
		for back := 0; n < len(text) && back < utf8.UTFMax-1 && !utf8.RuneStart(text[n]); back++ {
			n--
		}
		step, err := json.Marshal(text[:n])
		if err != nil {
			return err
		}
		out.Write(step[1 : len(step)-1])
		text = text[n:]
	}
	out.WriteByte('"')
	return nil
}

// chat3EncodedSize estimates v's encoding from its strings, with room for
// their escapes and the structure around them.
func chat3EncodedSize(v any) int {
	n := 64
	switch value := v.(type) {
	case chat3ReplayRaw:
		n += len(value)
	case string:
		n += len(value) + len(value)/16
	case map[string]any:
		for _, item := range value {
			n += chat3EncodedSize(item)
		}
	case []map[string]any:
		for _, item := range value {
			n += chat3EncodedSize(item)
		}
	case []any:
		for _, item := range value {
			n += chat3EncodedSize(item)
		}
	}
	return n
}

// chat3Post posts body with its opaque replay blocks in their original bytes;
// HTTP credential and status handling follows post's existing boundary.
func chat3Post(ctx context.Context, client *http.Client, address string, body map[string]any, headers map[string]string, diagnostic *string) (*http.Response, *wire.Reply) {
	raw, _, err := chat3ReplayEncoding(body)
	if err != nil {
		r := failed(wire.ReplyOutcomeInvalid, "upstream:encoding")
		return nil, &r
	}
	return postEncoded(ctx, client, address, raw, headers, diagnostic)
}
