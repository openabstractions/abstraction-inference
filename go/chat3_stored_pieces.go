package inference

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"sync"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// A stored list past one frame holds one message, and the body writes it
// part by part as the store hands it on (readPastFrame): its opening, each
// part as it arrives, then its closing. The bytes are the ones the whole
// message's projection gives. Memory holds one piece and one part.

// errStoredUnavailable ends a body whose stored list stopped reading before
// its end.
var errStoredUnavailable = errors.New("inference: stored chat content stopped reading")

// storedUnavailableReason tells the caller a stored text did not read to its
// end; sending the request again may succeed.
const storedUnavailableReason = "content:unavailable"

// pastFrameShape is what one read of a list past one frame learned of its
// one message: the counts that decide its projection's form, and its
// reasoning replay, which the list carries after the parts.
type pastFrameShape struct {
	role wire.Role
	// text counts inline text parts, stored the text parts by digest,
	// pictures the picture parts.
	text, stored, pictures int
	calls, results         int
	// blocks counts the parts that are a content block on Anthropic's wire.
	blocks    int
	reasoning []wire.ChatReplay
}

// pastFrameShapes keeps each list's shape for the run's later encodings.
type pastFrameShapes struct {
	mu     sync.Mutex
	shapes map[string]*pastFrameShape
}

// chat3LegacyPart is one chat part in the legacy request's words; its
// strings are shared, not copied.
func chat3LegacyPart(part *wire.ChatInputPart) wire.Part {
	return wire.Part{Kind: part.Kind, Text: part.Text, Digest: part.Digest,
		MediaType: part.MediaType, CallID: part.CallID, Name: part.Name, Arguments: part.Arguments}
}

// eachPart reads the list past one frame named digest and hands each part
// of its message to each, in order. The last piece's message, reasoning
// included, goes to last. A part each refuses, or a list that stops or
// differs from its digest, ends the read with that error.
func (s *chat3StoredSource) eachPart(ctx context.Context, digest string, each func(part *wire.ChatInputPart) error, last func(m *wire.ChatMessage)) error {
	var failed error
	_, reason := s.readPastFrame(ctx, digest, func(m *wire.ChatMessage, more bool) error {
		for i := range m.Parts {
			if err := each(&m.Parts[i]); err != nil {
				failed = err
				return err
			}
		}
		if !more && last != nil {
			last(m)
		}
		return nil
	})
	switch {
	case failed != nil:
		return failed
	case reason == "":
		return nil
	case reason == requestBusyReason:
		return errStoredBusy
	case reason == storedUnavailableReason:
		return errStoredUnavailable
	}
	return errStoredChanged
}

// shapeOf reads the list's message once for the run and keeps its shape.
func (run *chat3StoredRun) shapeOf(digest string) (*pastFrameShape, error) {
	run.source.pastFrame.mu.Lock()
	defer run.source.pastFrame.mu.Unlock()
	if shape := run.source.pastFrame.shapes[digest]; shape != nil {
		return shape, nil
	}
	shape := &pastFrameShape{}
	err := run.source.eachPart(run.ctx, digest, func(part *wire.ChatInputPart) error {
		switch part.Kind {
		case wire.PartKindText:
			if part.Digest != "" {
				shape.stored++
			} else {
				shape.text++
			}
		case wire.PartKindImage:
			shape.pictures++
		case wire.PartKindToolCall:
			shape.calls++
		case wire.PartKindToolResult:
			shape.results++
		default:
			return nil
		}
		shape.blocks++
		return nil
	}, func(m *wire.ChatMessage) {
		shape.role = m.Role
		shape.reasoning = append([]wire.ChatReplay(nil), m.Reasoning...)
	})
	if err != nil {
		return nil, err
	}
	if run.source.pastFrame.shapes == nil {
		run.source.pastFrame.shapes = map[string]*pastFrameShape{}
	}
	run.source.pastFrame.shapes[digest] = shape
	return shape, nil
}

// writePastFrame writes the one message of the list past one frame named
// digest, at its place index in the conversation. next starts one entry of
// the messages list. The message's reasoning is projected once, so each
// omitted seal is audited once.
func (run *chat3StoredRun) writePastFrame(out *bufio.Writer, write func(any) error, next func(), index int, digest string, cache anthropicCacheControls, audit func(chat3ReplayAudit)) (pictures bool, err error) {
	shape, err := run.shapeOf(digest)
	if err != nil {
		return false, err
	}
	var replay map[string]any
	if len(shape.reasoning) > 0 {
		chat := wire.ChatMessage{Role: shape.role, Reasoning: shape.reasoning}
		if projected := run.project(run.origin, index, wire.Message{Role: shape.role}, &chat, run.images, audit); len(projected) > 0 {
			replay = projected[0]
		}
	}
	if run.origin == router.WireOpenAICompatible {
		return shape.pictures > 0, run.writePastFrameOpenAI(out, write, next, digest, shape, replay)
	}
	return shape.pictures > 0, run.writePastFrameAnthropic(out, write, next, index, digest, shape, replay, cache)
}

// writePastFrameOpenAI spells the message as openAIBody does: its tool
// results as tool messages first, then the message with its content and
// tool calls. Each of those reads the list again.
func (run *chat3StoredRun) writePastFrameOpenAI(out *bufio.Writer, write func(any) error, next func(), digest string, shape *pastFrameShape, replay map[string]any) error {
	main := shape.role != wire.RoleTool && (shape.text+shape.stored+shape.pictures > 0 || shape.calls > 0)
	reasoning, replayed := replay["reasoning_content"]
	if shape.results > 0 {
		n := 0
		err := run.source.eachPart(run.ctx, digest, func(part *wire.ChatInputPart) error {
			if part.Kind != wire.PartKindToolResult {
				return nil
			}
			n++
			message := openAIToolMessage(chat3LegacyPart(part))
			if replayed && !main && n == shape.results {
				message["reasoning_content"] = reasoning
			}
			next()
			return write(message)
		}, nil)
		if err != nil {
			return err
		}
	}
	if !main {
		if shape.results == 0 && replay != nil {
			next()
			return write(replay)
		}
		return nil
	}
	next()
	out.WriteString(`{"content":`)
	content := shape.text + shape.stored + shape.pictures
	var err error
	switch {
	case shape.calls > 0 && content == 0:
		out.WriteString("null")
	case shape.pictures > 0:
		out.WriteByte('[')
		first := true
		err = run.source.eachPart(run.ctx, digest, func(part *wire.ChatInputPart) error {
			if part.Kind != wire.PartKindText && part.Kind != wire.PartKindImage {
				return nil
			}
			if !first {
				out.WriteByte(',')
			}
			first = false
			return write(openAIContentBlock(chat3LegacyPart(part), run.images))
		}, nil)
		out.WriteByte(']')
	default:
		// Text alone, inline or partly stored, is one string.
		out.WriteByte('"')
		err = run.source.eachPart(run.ctx, digest, func(part *wire.ChatInputPart) error {
			switch {
			case part.Kind != wire.PartKindText:
			case part.Digest != "":
				return run.source.writeText(run.ctx, out, part.Digest, storedPiece)
			default:
				writeJSONStringBody(out, part.Text)
			}
			return nil
		}, nil)
		out.WriteByte('"')
	}
	if err != nil {
		return err
	}
	if replayed {
		out.WriteString(`,"reasoning_content":`)
		if err := write(reasoning); err != nil {
			return err
		}
	}
	out.WriteString(`,"role":`)
	writeJSONString(out, shape.role.String())
	if shape.calls > 0 {
		out.WriteString(`,"tool_calls":[`)
		first := true
		err := run.source.eachPart(run.ctx, digest, func(part *wire.ChatInputPart) error {
			if part.Kind != wire.PartKindToolCall {
				return nil
			}
			if !first {
				out.WriteByte(',')
			}
			first = false
			return write(openAIToolCall(chat3LegacyPart(part)))
		}, nil)
		if err != nil {
			return err
		}
		out.WriteByte(']')
	}
	out.WriteByte('}')
	return nil
}

// writePastFrameAnthropic spells the message as anthropicBody does: its
// replayed reasoning blocks, then one block per part, in one read. A system
// message's text travels in the body's system field instead.
func (run *chat3StoredRun) writePastFrameAnthropic(out *bufio.Writer, write func(any) error, next func(), index int, digest string, shape *pastFrameShape, replay map[string]any, cache anthropicCacheControls) error {
	if shape.role == wire.RoleSystem {
		return nil
	}
	if shape.blocks == 0 {
		if replay != nil {
			next()
			return write(replay)
		}
		return nil
	}
	next()
	out.WriteString(`{"content":[`)
	first := true
	lead, _ := replay["content"].([]any)
	for _, block := range lead {
		if !first {
			out.WriteByte(',')
		}
		first = false
		if err := write(block); err != nil {
			return err
		}
	}
	j := 0
	err := run.source.eachPart(run.ctx, digest, func(part *wire.ChatInputPart) error {
		block := anthropicBlock(chat3LegacyPart(part), run.images)
		if block == nil {
			return nil
		}
		if marker := cache.Messages[index][j]; marker != nil {
			block["cache_control"] = marker
		}
		j++
		if !first {
			out.WriteByte(',')
		}
		first = false
		return write(block)
	}, nil)
	if err != nil {
		return err
	}
	role := "user"
	if shape.role == wire.RoleAssistant {
		role = "assistant"
	}
	out.WriteString(`],"role":`)
	writeJSONString(out, role)
	out.WriteByte('}')
	return nil
}

// chat3StoredSystemList names a stored system message past one frame; the
// body writes its text parts, joined by a blank line, as one JSON string
// or inside one, reading the list again.
type chat3StoredSystemList string

// writeSystemList writes the text parts of the system message in the list
// past one frame named digest, joined by a blank line, inside a JSON string.
func (s *chat3StoredSource) writeSystemList(ctx context.Context, out *bufio.Writer, digest string) error {
	first := true
	return s.eachPart(ctx, digest, func(part *wire.ChatInputPart) error {
		if part.Kind != wire.PartKindText {
			return nil
		}
		if !first {
			out.WriteString(`\n\n`)
		}
		first = false
		if part.Digest != "" {
			return s.writeText(ctx, out, part.Digest, storedPiece)
		}
		writeJSONStringBody(out, part.Text)
		return nil
	}, nil)
}

// chat3StoredSystemBlocks is a stored system message past one frame in a
// system field of blocks: one text block per text part, written from the
// list, each carrying the cache mark its part has in marks.
type chat3StoredSystemBlocks struct {
	ctx    context.Context
	source *chat3StoredSource
	digest string
	marks  map[int]json.RawMessage
}

// write writes the blocks as list entries, separated by commas; the list
// around them writes the comma ahead of the first.
func (b chat3StoredSystemBlocks) write(out *bufio.Writer, write func(any) error) error {
	j, first := -1, true
	return b.source.eachPart(b.ctx, b.digest, func(part *wire.ChatInputPart) error {
		j++
		if part.Kind != wire.PartKindText {
			return nil
		}
		var text any = part.Text
		if part.Digest != "" {
			text = chat3StoredText(part.Digest)
		}
		block := map[string]any{"type": "text", "text": text}
		if marker := b.marks[j]; marker != nil {
			block["cache_control"] = marker
		}
		if !first {
			out.WriteByte(',')
		}
		first = false
		return write(block)
	}, nil)
}
