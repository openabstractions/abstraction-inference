package inference

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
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
	// offset is how many stored messages come before messages.
	offset int
	// off is a request asked with reasoning off: it carries no seal of any
	// turn, listed or inline.
	off bool
	// withhold is a request whose server gets no earlier thought: some
	// earlier assistant message has none for it (chat3WithholdsThoughts).
	withhold bool
}

// unreplayed is chat as it travels: without its replay when the request
// asked for reasoning off, each block audited as reasoning_off, or when the
// request withholds every earlier thought, each block audited as
// incomplete_history.
func (in chat3ReplayInput) unreplayed(at int, chat *wire.ChatMessage) *wire.ChatMessage {
	if !in.off && !in.withhold || chat == nil || len(chat.Reasoning) == 0 {
		return chat
	}
	if in.audit != nil {
		reason := wire.SealOmissionIncompleteHistory
		if in.off {
			reason = wire.SealOmissionReasoningOff
		}
		for _, item := range chat.Reasoning {
			in.audit(chat3ReplayAudit{Message: at, Block: item.Block, Reason: reason})
		}
	}
	bare := *chat
	bare.Reasoning = nil
	return &bare
}

// withChat3Replay carries the original chat@3 history alongside its legacy
// projection until the selected upstream request is encoded. The caller owns
// admission and keeps messages immutable for the request lifetime.
func withChat3Replay(ctx context.Context, messages []wire.ChatMessage, off bool, audit func(chat3ReplayAudit)) context.Context {
	offset := 0
	if stored, _ := ctx.Value(chat3StoredKey{}).(*chat3StoredSource); stored != nil {
		offset = stored.messages
	}
	return context.WithValue(ctx, chat3ReplayContextKey{}, chat3ReplayInput{messages: messages, audit: audit, offset: offset, off: off})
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
		block, ok := anthropicSeal(seal.Bytes)
		if !ok {
			return &reason
		}
		if len(block) > chat3SealBytes {
			reason = wire.SealOmissionEncodedSize
			return &reason
		}
	}
	return nil
}

// chat3SealCounts counts messages' assistant messages and, by origin, those
// that carry a seal a server of that origin takes.
func chat3SealCounts(messages []wire.ChatMessage) (assistants int, sealed map[string]int) {
	for _, m := range messages {
		if m.Role != wire.RoleAssistant {
			continue
		}
		assistants++
		var counted []string
		for _, item := range m.Reasoning {
			origin := item.Seal.Origin
			if slices.Contains(counted, origin) || chat3ReplayOmission(item.Seal, origin) != nil {
				continue
			}
			counted = append(counted, origin)
			if sealed == nil {
				sealed = map[string]int{}
			}
			sealed[origin]++
		}
	}
	return assistants, sealed
}

// chat3WithholdsThoughts is the all-or-none rule: a server gets a chat's
// earlier thoughts all or none until a mixed history is shown to work
// there. A request in which some earlier assistant message, listed or
// inline, carries no seal for origin while another does sends none, and
// reasons as asked. Anthropic's wire is shown: it needs only the
// newest tool loop's thinking and is sent every seal that remains.
func chat3WithholdsThoughts(ctx context.Context, origin string, messages []wire.ChatMessage) bool {
	if origin == router.WireAnthropicMessages {
		return false
	}
	assistants, sealed := chat3SealCounts(messages)
	carried := sealed[origin]
	if source, _ := ctx.Value(chat3StoredKey{}).(*chat3StoredSource); source != nil {
		assistants += source.assistants
		carried += source.sealed[origin]
	}
	return carried > 0 && carried < assistants
}

// chat3ApplyReplay follows the request projection's message order. Providers
// receive only opaque seals; public reasoning text never enters this path.
func chat3ApplyReplay(ctx context.Context, origin string, req wire.Request, body map[string]any, images map[string][]byte, cache anthropicCacheControls) {
	input, ok := ctx.Value(chat3ReplayContextKey{}).(chat3ReplayInput)
	if !ok && len(cache.Messages) == 0 {
		return
	}
	if input.withhold = chat3WithholdsThoughts(ctx, origin, input.messages); input.withhold {
		log.Printf("inference: some earlier assistant messages of a chat carry no thought for %s; the request sends none and reasons as asked", origin)
	}
	var messages []map[string]any
	for i, message := range req.Messages {
		var chat *wire.ChatMessage
		if i < len(input.messages) {
			chat = input.unreplayed(input.offset+i, &input.messages[i])
		}
		messages = append(messages, chat3ProjectReplayed(origin, i, input.offset+i, message, chat, images, input.audit, cache)...)
	}
	body["messages"] = messages
}

// chat3ProjectMessage is one message as origin's body spells it, with its
// replayed reasoning; at is its place in the whole conversation.
func chat3ProjectMessage(origin string, at int, message wire.Message, chat *wire.ChatMessage, images map[string][]byte, audit func(chat3ReplayAudit)) []map[string]any {
	return chat3ProjectReplayed(origin, at, at, message, chat, images, audit, anthropicCacheControls{})
}

func chat3ProjectReplayed(origin string, _, at int, message wire.Message, chat *wire.ChatMessage, images map[string][]byte, audit func(chat3ReplayAudit), cache anthropicCacheControls) []map[string]any {
	one := wire.Request{Messages: []wire.Message{message}}
	var projected []map[string]any
	if origin == router.WireOpenAICompatible {
		projected, _ = openAIBody("", one, images)["messages"].([]map[string]any)
	} else {
		projected, _ = anthropicBody("", one, images)["messages"].([]map[string]any)
		cache.applyMessage(at, projected)
	}
	if chat == nil || len(chat.Reasoning) == 0 {
		return projected
	}
	var replay []wire.ChatReplay
	for _, item := range chat.Reasoning {
		why := chat3ReplayOmission(item.Seal, origin)
		if message.Role != wire.RoleAssistant || chat.Role != wire.RoleAssistant {
			reason := wire.SealOmissionIncompatibleOrigin
			why = &reason
		}
		if why != nil {
			if audit != nil {
				audit(chat3ReplayAudit{Message: at, Block: item.Block, Reason: *why})
			}
			continue
		}
		replay = append(replay, item)
	}
	if len(replay) == 0 {
		return projected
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
				if audit != nil {
					audit(chat3ReplayAudit{Message: at, Block: item.Block, Reason: wire.SealOmissionEncodedSize})
				}
			}
		} else {
			assistant["reasoning_content"] = string(raw)
		}
	} else {
		blocks := make([]any, 0, len(replay))
		for _, item := range replay {
			// The block as the wire spells it, encoded again from the
			// fields chat3ReplayOmission checked.
			block, _ := anthropicSeal(item.Seal.Bytes)
			blocks = append(blocks, chat3ReplayRaw(block))
		}
		if content, ok := assistant["content"].([]map[string]any); ok {
			for _, block := range content {
				blocks = append(blocks, block)
			}
		}
		assistant["content"] = blocks
	}
	return projected
}

// chat3ReplayRaw is a reasoning block this provider encoded from a seal's
// checked fields (anthropicSeal); the encoder writes it as it stands.
type chat3ReplayRaw []byte

// chat3ReplayEncoding is chat3EncodeTo's output in one buffer.
func chat3ReplayEncoding(v any) (encoded []byte, opaque bool, err error) {
	var out bytes.Buffer
	opaque, err = chat3EncodeTo(&out, v, nil)
	return out.Bytes(), opaque, err
}

// chat3StoredText is a part text or arguments the body names by digest; the
// encoder writes it from storage as a JSON string.
type chat3StoredText string

// chat3StoredJSON is a tool call's arguments the body names by digest and
// carries as JSON text, written from storage as it stands.
type chat3StoredJSON string

// chat3TextPieces is one JSON string joined from inline strings and stored
// texts, in order.
type chat3TextPieces []any

// chat3EncodeTo writes v to w as encoding/json does, map keys in order, except
// that an opaque replay block keeps its bytes: encoding/json compacts
// RawMessage. Strings are escaped straight into one encodeStep buffer, so the
// encoding holds no copy of the content however long it is. opaque reports a
// replay block.
//
// text writes a stored text, quoted or as part of a joined string; nil
// refuses one.
func chat3EncodeTo(w io.Writer, v any, text func(out *bufio.Writer, digest string, how storedWrite) error) (opaque bool, err error) {
	tally := &tallyWriter{w: w}
	out := bufio.NewWriterSize(tally, encodeStep)
	at := encodeAt{pos: func() int64 { return tally.n + int64(out.Buffered()) }}
	at.counter, _ = w.(*countingWriter)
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
		case *chat3StoredRun:
			return value.write(out, write, at)
		case dataURL:
			if value.data != nil || value.digest == "" {
				value.writeJSON(out)
				return nil
			}
			if text == nil {
				return errStoredChanged
			}
			out.WriteByte('"')
			writeJSONStringBody(out, "data:"+value.mediaType+";base64,")
			if err := text(out, value.digest, storedPicture); err != nil {
				return err
			}
			out.WriteByte('"')
		case base64Data:
			if value.data != nil || value.digest == "" {
				out.WriteByte('"')
				encoder := base64.NewEncoder(base64.StdEncoding, out)
				//unchecked: a bufio.Writer keeps its first error for the caller's Flush
				encoder.Write(value.data)
				//unchecked: as above
				encoder.Close()
				out.WriteByte('"')
				return nil
			}
			if text == nil {
				return errStoredChanged
			}
			out.WriteByte('"')
			if err := text(out, value.digest, storedPicture); err != nil {
				return err
			}
			out.WriteByte('"')
		case chat3StoredText:
			if text == nil {
				return errStoredChanged
			}
			return text(out, string(value), storedQuoted)
		case chat3StoredJSON:
			if text == nil {
				return errStoredChanged
			}
			return text(out, string(value), storedRaw)
		case chat3StoredSystemBlocks:
			return value.write(out, write)
		case chat3StoredSystemList:
			if text == nil {
				return errStoredChanged
			}
			out.WriteByte('"')
			if err := text(out, string(value), storedSystemList); err != nil {
				return err
			}
			out.WriteByte('"')
		case chat3TextPieces:
			out.WriteByte('"')
			for _, piece := range value {
				switch piece := piece.(type) {
				case string:
					writeJSONStringBody(out, piece)
				case chat3StoredText:
					if text == nil {
						return errStoredChanged
					}
					if err := text(out, string(piece), storedPiece); err != nil {
						return err
					}
				case chat3StoredSystemList:
					if text == nil {
						return errStoredChanged
					}
					if err := text(out, string(piece), storedSystemList); err != nil {
						return err
					}
				}
			}
			out.WriteByte('"')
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
				writeJSONString(out, k)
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
			writeJSONString(out, value)
		default:
			encoded, err := json.Marshal(v)
			if err != nil {
				return err
			}
			out.Write(encoded)
		}
		return nil
	}
	if err = write(v); err != nil {
		return opaque, err
	}
	return opaque, out.Flush()
}

// encodeStep is the most of a body held at a time while it is written.
const encodeStep = 64 << 10

const jsonHex = "0123456789abcdef"

// writeJSONString writes text as encoding/json spells a string, with its HTML
// escapes, invalid UTF-8 as U+FFFD and U+2028 and U+2029 escaped. A run of
// characters that need no escape is written as it stands.
func writeJSONString(out *bufio.Writer, text string) {
	out.WriteByte('"')
	writeJSONStringBody(out, text)
	out.WriteByte('"')
}

// writeJSONStringBody is writeJSONString without the quotes, for a string
// written in pieces that each end on a whole character.
func writeJSONStringBody(out *bufio.Writer, text string) {
	start := 0
	for i := 0; i < len(text); {
		if b := text[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			out.WriteString(text[start:i])
			switch b {
			case '\\', '"':
				out.WriteByte('\\')
				out.WriteByte(b)
			case '\b':
				out.WriteString(`\b`)
			case '\f':
				out.WriteString(`\f`)
			case '\n':
				out.WriteString(`\n`)
			case '\r':
				out.WriteString(`\r`)
			case '\t':
				out.WriteString(`\t`)
			default:
				out.WriteString(`\u00`)
				out.WriteByte(jsonHex[b>>4])
				out.WriteByte(jsonHex[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(text[i:])
		if c == utf8.RuneError && size == 1 {
			out.WriteString(text[start:i])
			out.WriteString(`\ufffd`)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			out.WriteString(text[start:i])
			out.WriteString(`\u202`)
			out.WriteByte(jsonHex[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	out.WriteString(text[start:])
}

// chat3Post posts body with its opaque replay blocks in their original bytes;
// HTTP credential and status handling follows post's existing boundary. The
// body is never held whole: one pass counts its length, and each send,
// a retry's included, encodes it again as the transport reads it. The caller
// keeps body unchanged until the response ends.
func chat3Post(ctx context.Context, client *http.Client, address string, body map[string]any, headers map[string]string, diagnostic *string, history bool) (*http.Response, *wire.Reply) {
	var text func(*bufio.Writer, string, storedWrite) error
	if source, _ := ctx.Value(chat3StoredKey{}).(*chat3StoredSource); source != nil {
		text = func(out *bufio.Writer, digest string, how storedWrite) error {
			return source.writeText(ctx, out, digest, how)
		}
	}
	open := func() io.ReadCloser {
		r, w := io.Pipe()
		// A send the transport abandons unread ends with the request.
		stop := context.AfterFunc(ctx, func() { r.CloseWithError(context.Cause(ctx)) })
		go func() {
			defer stop()
			_, err := chat3EncodeTo(w, body, text)
			//unchecked: the transport reads the pipe's end or its error
			w.CloseWithError(err)
		}()
		return r
	}
	// The body goes counted: the same encoder runs into a counter, then
	// into the connection, and again for a retry.
	var length countingWriter
	if _, err := chat3EncodeTo(&length, body, text); err != nil {
		r := failed(wire.ReplyOutcomeInvalid, "upstream:encoding")
		switch {
		case errors.Is(err, errStoredBusy):
			r = failed(wire.ReplyOutcomeUnavailable, requestBusyReason)
		case errors.Is(err, errStoredChanged):
			r = failed(wire.ReplyOutcomeInvalid, storedUnknownReason)
		case errors.Is(err, errStoredUnavailable):
			r = failed(wire.ReplyOutcomeUnavailable, storedUnavailableReason)
		}
		return nil, &r
	}
	return postBody(ctx, client, address, int64(length), open, headers, diagnostic, history)
}

// encodeAt is where an encoding stands: pos is the bytes written so far, and
// counter is set when the encoding only counts them.
type encodeAt struct {
	pos     func() int64
	counter *countingWriter
}

// tallyWriter counts the bytes it passes on to w.
type tallyWriter struct {
	w io.Writer
	n int64
}

func (t *tallyWriter) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	t.n += int64(n)
	return n, err
}

// countingWriter counts the bytes written to it and keeps none.
type countingWriter int64

func (c *countingWriter) Write(p []byte) (int, error) {
	*c += countingWriter(len(p))
	return len(p), nil
}
