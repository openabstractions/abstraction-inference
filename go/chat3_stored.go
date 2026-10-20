package inference

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"net/http"
	"slices"
	"sync"
	"unicode/utf8"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatlists"
	router "github.com/openabstractions/abstraction-router/go"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// StoredTextReader opens chat text a subject stored under input:text for a
// chat request the same subject starts. The reader
// yields the stored bytes in order; the caller verifies them against digest.
// Text another subject stored reads ContentUnknown.
type StoredTextReader func(ctx context.Context, subject Subject, digest string) (io.ReadCloser, ContentOutcome)

// storedListMax is the most one stored message list holds: one frame.
const storedListMax = int64(listen.DefaultMaxFrame)

// storedUnknownReason tells the caller a stored text it named is not here
// to read: it sends that text again.
const storedUnknownReason = "content:unknown"

// storedLengthReason tells the caller a body stopped because a stored list
// wrote another length than declared; sending the request again succeeds.
const storedLengthReason = "upstream:length"

// errStoredChanged ends a body whose stored content no longer matches its
// digest, before the body's end.
var errStoredChanged = errors.New("inference: stored chat content changed")

// errStoredLengthChanged ends a body whose stored list wrote another length
// than the counting pass declared for it.
var errStoredLengthChanged = errors.New("inference: stored list length changed")

// chat3StoredSource reads one request's stored message lists and stored part
// texts for its subject.
type chat3StoredSource struct {
	lists   []string
	subject Subject
	open    StoredTextReader
	// messages is how many messages the lists hold, counted by the check.
	messages int
	// assistants and sealed count the lists' assistant messages and, by
	// origin, those with a seal (chat3SealCounts), for the all-or-none rule.
	assistants int
	sealed     map[string]int
	// texts are the part digests the check verified, inline and stored, in
	// the order it met them; checked says what each one holds.
	texts   []string
	checked map[string]checkedPart
	// hold names a list's part texts to the operation as soon as the list is
	// read, so the store keeps them while the check waits. Nil holds nothing.
	hold func(digests []string)
	// system is the text of the stored system messages, strings and stored
	// texts in order, for a wire that carries system text apart.
	system []storedSystem
	// pictures opens the pictures a body writes as it reads them; nil keeps
	// pictures in memory.
	pictures contentOpener
	// requests counts each decoded list against the caller's share while it
	// is held, as a received frame is counted.
	requests *listen.RequestTable
	// report writes one warning line for the runtime's log.
	report func(error)
	caller listen.RequestCaller
	// remembered holds what earlier checks learned of lists by digest.
	remembered *checkedLists
	// lengths holds each list's encoded length by digest and body shape.
	lengths *listLengths
	// holdText holds the lists in the store and answers their sizes; release
	// ends that hold.
	holdText func(subject Subject, digests []string) ([]int64, func())
	release  func()
	// pastFrame keeps the shape of each list past one frame the body reads.
	pastFrame pastFrameShapes
}

// endHold ends the store's hold on the lists, once the operation names them
// or the request is refused.
func (s *chat3StoredSource) endHold() {
	if s != nil && s.release != nil {
		s.release()
		s.release = nil
	}
}

// checkedPart is what the check learned of one stored part text.
type checkedPart struct {
	// object and null say a tool call's arguments are a JSON object or
	// null; neither is a text checked only as text.
	object, null bool
	// inline is the most the text takes written inline in a JSON string.
	inline int64
}

// errStoredBusy ends a body whose next stored list does not fit what the
// caller's share has free.
var errStoredBusy = errors.New("inference: " + requestBusyReason)

func chat3StoredOf(ctx context.Context, p *Provider, subject Subject, request wire.RequestV4, host *router.Host) *chat3StoredSource {
	// A body this runtime writes reads pictures as it sends them.
	var pictures contentOpener
	if host != nil && (host.Wire == router.WireOpenAICompatible || host.Wire == router.WireAnthropicMessages) {
		pictures = p.cfg.OpenContent
	}
	if len(request.Content.MessageLists) == 0 && len(request.Content.ToolLists) == 0 && !chat3PartDigests(request.Content.Messages) && (pictures == nil || !chat3Pictures(request.Content.Messages)) {
		return nil
	}
	return &chat3StoredSource{lists: request.Content.MessageLists, subject: subject, open: p.cfg.StoredText,
		requests: p.requests, report: p.report, caller: requestCallerOf(ctx), pictures: pictures, remembered: p.checkedLists, lengths: p.listLengths, holdText: p.cfg.HoldStoredText}
}

// chat3Pictures reports whether a message carries a picture.
func chat3Pictures(messages []wire.ChatMessage) bool {
	for _, message := range messages {
		for _, part := range message.Parts {
			if part.Kind == wire.PartKindImage {
				return true
			}
		}
	}
	return false
}

// checkPictures reads every picture req names through once: its digest,
// and that its bytes sniff as its media type. Nothing bounds its size.
func (s *chat3StoredSource) checkPictures(ctx context.Context, req wire.Request) (wire.StartOutcome, string) {
	seen := map[string]string{}
	for _, message := range req.Messages {
		for _, part := range message.Parts {
			if part.Kind != wire.PartKindImage {
				continue
			}
			if kind, ok := seen[part.Digest]; ok {
				if kind != part.MediaType {
					return wire.StartOutcomeInvalid, "content:media-type"
				}
				continue
			}
			kind, outcome, reason := s.checkPicture(ctx, part.Digest)
			if reason != "" {
				return outcome, reason
			}
			if kind != part.MediaType {
				return wire.StartOutcomeInvalid, "content:media-type"
			}
			seen[part.Digest] = kind
		}
	}
	return wire.StartOutcomeAccepted, ""
}

func (s *chat3StoredSource) checkPicture(ctx context.Context, digest string) (string, wire.StartOutcome, string) {
	r, outcome := s.pictures(WithInputProfile(ctx, InputImage), s.subject, digest)
	switch outcome {
	case ContentResolved:
	case ContentUnknown:
		return "", wire.StartOutcomeInvalid, "content:unknown"
	case ContentForbidden:
		return "", wire.StartOutcomeForbidden, chatImageReadForbidden
	default:
		return "", wire.StartOutcomeUnavailable, "content:unavailable"
	}
	//unchecked: a read-only stream; its read errors are the answer
	defer r.Close()
	sum := sha256.New()
	head := make([]byte, 512)
	n, err := io.ReadFull(r, head)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return "", wire.StartOutcomeUnavailable, "content:unavailable"
	}
	sum.Write(head[:n])
	if _, err := io.CopyBuffer(sum, r, make([]byte, encodeStep)); err != nil {
		return "", wire.StartOutcomeUnavailable, "content:unavailable"
	}
	if contentdigest.Hex(sum.Sum(nil)) != digest {
		return "", wire.StartOutcomeInvalid, "content:digest"
	}
	return http.DetectContentType(head[:n]), wire.StartOutcomeAccepted, ""
}

// writePicture writes one picture's base64 as it reads it again. Bytes that
// no longer match the digest end the body.
func (s *chat3StoredSource) writePicture(ctx context.Context, out *bufio.Writer, digest string) error {
	if s.pictures == nil {
		return errStoredChanged
	}
	r, outcome := s.pictures(WithInputProfile(ctx, InputImage), s.subject, digest)
	if outcome != ContentResolved {
		return errStoredChanged
	}
	//unchecked: a read-only stream; its read errors end the body
	defer r.Close()
	sum := sha256.New()
	encoder := base64.NewEncoder(base64.StdEncoding, out)
	if _, err := io.CopyBuffer(io.MultiWriter(encoder, sum), r, make([]byte, encodeStep)); err != nil {
		return err
	}
	//unchecked: a bufio.Writer keeps its first error for the caller's Flush
	encoder.Close()
	if contentdigest.Hex(sum.Sum(nil)) != digest {
		return errStoredChanged
	}
	return nil
}

// chat3PartDigests reports whether a message names a text, tool call or tool
// result by digest.
func chat3PartDigests(messages []wire.ChatMessage) bool {
	for _, message := range messages {
		for _, part := range message.Parts {
			if part.Digest != "" && part.Kind != wire.PartKindImage {
				return true
			}
		}
	}
	return false
}

// openText opens one stored object of the subject's.
func (s *chat3StoredSource) openText(ctx context.Context, digest string) (io.ReadCloser, wire.StartOutcome, string) {
	if s.open == nil {
		return nil, wire.StartOutcomeUnavailable, "content:unavailable"
	}
	r, outcome := s.open(ctx, s.subject, digest)
	switch outcome {
	case ContentResolved:
		return r, wire.StartOutcomeAccepted, ""
	case ContentUnknown, ContentForbidden:
		// Another subject's text reads as text the store lacks.
		return nil, wire.StartOutcomeInvalid, "content:unknown"
	default:
		return nil, wire.StartOutcomeUnavailable, "content:unavailable"
	}
}

// checkText reads one stored part text through once, a read step at a time:
// it verifies the digest and that the bytes are UTF-8, and a tool call's
// arguments that they are one JSON object or null.
func (s *chat3StoredSource) checkText(ctx context.Context, digest string, arguments bool) (wire.StartOutcome, string) {
	if part, ok := s.checked[digest]; ok && (!arguments || part.object || part.null) {
		return wire.StartOutcomeAccepted, ""
	}
	r, outcome, reason := s.openText(ctx, digest)
	if reason != "" {
		return outcome, reason
	}
	//unchecked: a read-only stream; its read errors are the answer
	defer r.Close()
	text := &checkedText{r: r, sum: sha256.New()}
	null := false
	if arguments {
		var ok bool
		if null, ok = jsonObjectOrNull(json.NewDecoder(text)); !ok {
			if text.err != nil && !text.invalid {
				return wire.StartOutcomeUnavailable, "content:unavailable"
			}
			if text.invalid {
				return wire.StartOutcomeInvalid, "content:text"
			}
			return wire.StartOutcomeInvalid, "part:tool_call"
		}
	}
	if _, err := io.Copy(io.Discard, text); err != nil || text.err != nil {
		if text.invalid {
			return wire.StartOutcomeInvalid, "content:text"
		}
		return wire.StartOutcomeUnavailable, "content:unavailable"
	}
	if len(text.carry) > 0 {
		return wire.StartOutcomeInvalid, "content:text"
	}
	if contentdigest.Hex(text.sum.Sum(nil)) != digest {
		return wire.StartOutcomeInvalid, "content:digest"
	}
	if s.checked == nil {
		s.checked = map[string]checkedPart{}
	}
	if _, ok := s.checked[digest]; !ok {
		s.texts = append(s.texts, digest)
	}
	s.checked[digest] = checkedPart{object: arguments && !null, null: null, inline: text.inline}
	return wire.StartOutcomeAccepted, ""
}

// checkedText hashes a stored text as it is read and refuses bytes that are
// not UTF-8, keeping a character cut by a read step for the next one.
type checkedText struct {
	r       io.Reader
	sum     hash.Hash
	carry   []byte
	err     error
	invalid bool
	// inline counts the bytes as a JSON string spells them, generously:
	// six for each byte an encoder may escape.
	inline int64
}

func (t *checkedText) Read(p []byte) (int, error) {
	if t.err != nil {
		return 0, t.err
	}
	n, err := t.r.Read(p)
	t.sum.Write(p[:n])
	for _, b := range p[:n] {
		switch {
		case b < 0x20, b == '"', b == '\\', b == '<', b == '>', b == '&', b == 0xe2:
			t.inline += 6
		default:
			t.inline++
		}
	}
	chunk := append(t.carry, p[:n]...)
	end := utf8Complete(chunk)
	if !utf8.Valid(chunk[:end]) {
		t.invalid, t.err = true, errStoredChanged
		return 0, t.err
	}
	t.carry = append(t.carry[:0], chunk[end:]...)
	if err != nil && err != io.EOF {
		t.err = err
	}
	return n, err
}

// jsonObjectOrNull reads one JSON value, a token at a time, and reports
// whether it is null and whether it is an object or null with nothing after.
func jsonObjectOrNull(decoder *json.Decoder) (null, ok bool) {
	first, err := decoder.Token()
	if err != nil {
		return false, false
	}
	switch first {
	case nil:
		null = true
	case json.Delim('{'):
		for depth := 1; depth > 0; {
			token, err := decoder.Token()
			if err != nil {
				return false, false
			}
			switch token {
			case json.Delim('{'), json.Delim('['):
				depth++
			case json.Delim('}'), json.Delim(']'):
				depth--
			}
		}
	default:
		return false, false
	}
	if _, err := decoder.Token(); err != io.EOF {
		return false, false
	}
	return null, true
}

// utf8Complete is how much of b ends on a whole UTF-8 character: a character
// cut by the end of a read step waits for the next step.
func utf8Complete(b []byte) int {
	for back := 1; back <= utf8.UTFMax-1 && back <= len(b); back++ {
		if utf8.RuneStart(b[len(b)-back]) {
			if utf8.FullRune(b[len(b)-back:]) {
				return len(b)
			}
			return len(b) - back
		}
	}
	return len(b)
}

// checkParts checks every part a message names by digest. A part goes by
// digest only when its message, with the part inline, encodes past one
// frame; a smaller one reads as an invalid part:text.
func (s *chat3StoredSource) checkParts(ctx context.Context, message wire.ChatMessage) (wire.StartOutcome, string) {
	encoded := int64(-1)
	for _, part := range message.Parts {
		if part.Digest == "" || part.Kind == wire.PartKindImage {
			continue
		}
		if outcome, reason := s.checkText(ctx, part.Digest, part.Kind == wire.PartKindToolCall); reason != "" {
			return outcome, reason
		}
		if encoded < 0 {
			encoded = int64(len(wire.EncodeChatMessageAt(&message, 1)))
		}
		if encoded+s.checked[part.Digest].inline <= storedListMax {
			return wire.StartOutcomeInvalid, "part:text"
		}
	}
	return wire.StartOutcomeAccepted, ""
}

// listTexts names the part texts a decoded list holds by digest.
func listTexts(messages []wire.ChatMessage) []string {
	var digests []string
	for _, message := range messages {
		for _, part := range message.Parts {
			if part.Digest != "" && part.Kind != wire.PartKindImage {
				digests = append(digests, part.Digest)
			}
		}
	}
	return digests
}

// storedWrite is how a stored text goes into a JSON body.
type storedWrite int

const (
	// storedQuoted is a JSON string.
	storedQuoted storedWrite = iota
	// storedPiece is the inside of a JSON string joined from several.
	storedPiece
	// storedRaw is the JSON text itself, a tool call's arguments; null is
	// written as the empty object.
	storedRaw
	// storedPicture is a picture's base64, inside a JSON string.
	storedPicture
	// storedSystemList is a stored system message's text parts, joined by
	// a blank line, inside a JSON string (chat3StoredSystemList).
	storedSystemList
)

// writeText writes one stored part text, read again a step at a time. Bytes
// that no longer match the digest end the body.
func (s *chat3StoredSource) writeText(ctx context.Context, out *bufio.Writer, digest string, how storedWrite) error {
	if how == storedPicture {
		return s.writePicture(ctx, out, digest)
	}
	if how == storedSystemList {
		return s.writeSystemList(ctx, out, digest)
	}
	if how == storedRaw && s.checked[digest].null {
		out.WriteString("{}")
		return nil
	}
	if how == storedRaw && !s.checked[digest].object {
		return errStoredChanged
	}
	r, _, reason := s.openText(ctx, digest)
	if reason != "" {
		return errStoredChanged
	}
	//unchecked: a read-only stream; its read errors end the body
	defer r.Close()
	sum := sha256.New()
	step := make([]byte, encodeStep)
	carry := 0
	if how == storedQuoted {
		out.WriteByte('"')
	}
	for {
		n, err := r.Read(step[carry:])
		sum.Write(step[carry : carry+n])
		chunk := step[:carry+n]
		end := utf8Complete(chunk)
		if err == io.EOF {
			end = len(chunk)
		}
		if how == storedRaw {
			out.Write(chunk[:end])
		} else {
			writeJSONStringBody(out, string(chunk[:end]))
		}
		carry = copy(step, chunk[end:])
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if how == storedQuoted {
		out.WriteByte('"')
	}
	if contentdigest.Hex(sum.Sum(nil)) != digest {
		return errStoredChanged
	}
	return nil
}

// list reads one stored list whole, verifies its digest and decodes it. A
// list holds at most one frame, so this is the operation's one decoded list.
//
// The decoded list counts against the caller's share by its weight
// (RequestWeight) until the caller runs release: over the whole share it
// reads as a context overflow, and over what is free now as busy.
func (s *chat3StoredSource) list(ctx context.Context, digest string, decode func([]byte) ([]wire.ChatMessage, bool)) ([]wire.ChatMessage, int, func(), wire.StartOutcome, string) {
	r, outcome, reason := s.openText(ctx, digest)
	if reason != "" {
		return nil, 0, nil, outcome, reason
	}
	//unchecked: a read-only stream; its read errors are the answer
	defer r.Close()
	buffer := storedListBuffers.Get().(*[]byte)
	encoded, err := readAtMost(r, *buffer)
	defer func() {
		// The buffer held chat text; it goes back empty.
		clear(encoded)
		storedListBuffers.Put(buffer)
	}()
	if err != nil {
		return nil, 0, nil, wire.StartOutcomeUnavailable, "content:unavailable"
	}
	if int64(len(encoded)) > storedListMax {
		return nil, 0, nil, 0, listPastFrame
	}
	if sum := sha256.Sum256(encoded); contentdigest.Hex(sum[:]) != digest {
		return nil, 0, nil, wire.StartOutcomeInvalid, "content:digest"
	}
	release := func() {}
	if s.requests != nil {
		release, err = s.requests.Take(s.caller, RequestWeight(encoded))
		switch {
		case errors.Is(err, listen.ErrFrameTooLarge):
			return nil, 0, nil, wire.StartOutcomeInvalid, overflowReasonPrefix + "0:0"
		case err != nil:
			return nil, 0, nil, wire.StartOutcomeUnavailable, requestBusyReason
		}
	}
	// The decoded messages copy their strings out of the buffer.
	messages, ok := decode(encoded)
	if !ok {
		release()
		return nil, 0, nil, wire.StartOutcomeInvalid, "message_lists"
	}
	return messages, len(encoded), release, 0, ""
}

// chat3HasLists reports a chat@4 run whose stored lists carry messages.
func chat3HasLists(ctx context.Context) bool {
	run, _ := ctx.Value(chat3RunKey{}).(*chat3Run)
	return run != nil && len(run.request.Content.MessageLists) > 0
}

// errPieceRefused is each's refusal of a piece readPastFrame handed on.
var errPieceRefused = errors.New("inference: a stored message was refused")

// listPastFrame is list's answer for a list longer than one frame, which
// holds one message and is read in steps (readPastFrame).
const listPastFrame = "list:past-frame"

// readPastFrame reads a stored list past one frame as it arrives, its one
// message handed to each in pieces (chatlists.ReadMessages): memory holds one
// part and one piece. A list of another form or digest is invalid.
func (s *chat3StoredSource) readPastFrame(ctx context.Context, digest string, each func(m *wire.ChatMessage, more bool) error) (wire.StartOutcome, string) {
	r, outcome, reason := s.openText(ctx, digest)
	if reason != "" {
		return outcome, reason
	}
	//unchecked: a read-only stream; its read errors are the answer
	defer r.Close()
	switch err := chatlists.ReadMessages(r, digest, int(storedListMax), each); {
	case err == nil:
		return wire.StartOutcomeAccepted, ""
	case errors.Is(err, chatlists.ErrNotTheList):
		return wire.StartOutcomeInvalid, "content:digest"
	case errors.Is(err, errStoredBusy):
		return wire.StartOutcomeUnavailable, requestBusyReason
	case errors.Is(err, errPieceRefused):
		// each kept its own reason for the caller.
		return wire.StartOutcomeInvalid, "message_lists"
	default:
		return wire.StartOutcomeUnavailable, "content:unavailable"
	}
}

// decodeStoredList decodes a stored list for Start's check.
var decodeStoredList = decodeChatMessageList

// decodeChatMessageList decodes the canonical encoding of one
// list<ChatMessage>: '[', the messages separated by ',', then ']'.
func decodeChatMessageList(encoded []byte) ([]wire.ChatMessage, bool) {
	if len(encoded) < 2 || encoded[0] != '[' || encoded[len(encoded)-1] != ']' {
		return nil, false
	}
	body := encoded[1 : len(encoded)-1]
	var messages []wire.ChatMessage
	for at := 0; at < len(body); {
		if len(messages) > 0 {
			if body[at] != ',' {
				return nil, false
			}
			at++
		}
		message, n, err := wire.DecodeChatMessageAt(body[at:], 1, 64)
		if err != nil || n == 0 {
			return nil, false
		}
		messages = append(messages, *message)
		at += n
	}
	return messages, len(messages) > 0
}

// check reads every stored list once, before the request's history entry is
// reserved and before upstream spend: it verifies each digest,
// checks each message as an inline one is checked and counts the messages.
// It returns the image parts the stored messages carry, so they are resolved
// and named as the request's input with the inline ones.
func (s *chat3StoredSource) check(ctx context.Context) ([]wire.Message, wire.StartOutcome, string) {
	s.messages, s.system, s.assistants, s.sealed = 0, nil, 0, nil
	var images []wire.Message
	// One step holds every list this subject stored and answers its size, so
	// the store keeps them from here on; a list it lacks reads as unknown.
	var sizes []int64
	if s.holdText != nil && s.release == nil {
		sizes, s.release = s.holdText(s.subject, s.lists)
		for i, size := range sizes {
			if size < 0 {
				// What was remembered of a list the store lacks goes with it.
				s.forgetList(s.lists[i])
				s.endHold()
				return nil, wire.StartOutcomeInvalid, "content:unknown"
			}
		}
	}
	previous := 0
	for i, digest := range s.lists {
		if c, _ := s.remembered.Get(digest); c != nil {
			size := c.size
			if sizes != nil {
				size = int(sizes[i])
			}
			var outcome wire.StartOutcome
			var reason string
			if images, outcome, reason = s.checkRemembered(ctx, digest, c, sizes != nil, i > 0 && int64(previous+size-1) <= storedListMax, images); reason != "" {
				return nil, outcome, reason
			}
			previous = size
			continue
		}
		messages, size, release, outcome, reason := s.list(ctx, digest, decodeStoredList)
		if reason == listPastFrame {
			// One message past a frame: each piece is checked as it
			// arrives, and the list is not remembered. The body writes it
			// in the same pieces, so its size takes nothing of the
			// caller's share.
			// A system message's texts are not kept: the body reads them
			// again from the list.
			var failed wire.StartOutcome
			var why string
			system, at, offset := len(s.system), s.messages, 0
			var texts []int
			outcome, reason = s.readPastFrame(ctx, digest, func(m *wire.ChatMessage, more bool) error {
				if s.hold != nil {
					s.hold(listTexts([]wire.ChatMessage{*m}))
				}
				images, failed, why = s.checkList(ctx, []wire.ChatMessage{*m}, images)
				if why != "" {
					return errPieceRefused
				}
				for _, text := range s.system[system:] {
					texts = append(texts, offset+text.part)
				}
				offset += len(m.Parts)
				clear(s.system[system:])
				s.system = s.system[:system]
				if more {
					s.messages--
				}
				return nil
			})
			if why != "" {
				outcome, reason = failed, why
			}
			if reason != "" {
				return nil, outcome, reason
			}
			if len(texts) > 0 {
				s.system = append(s.system, storedSystem{message: at, text: chat3StoredSystemList(digest), texts: texts})
			}
			previous = int(storedListMax) + 1
			continue
		}
		if reason != "" {
			return nil, outcome, reason
		}
		// Lists close greedily: two neighbours together pass one frame.
		if i > 0 && int64(previous+size-1) <= storedListMax {
			release()
			return nil, wire.StartOutcomeInvalid, "message_lists"
		}
		previous = size
		if s.hold != nil {
			s.hold(listTexts(messages))
		}
		system, before, count := len(s.system), len(images), s.messages
		images, outcome, reason = s.checkList(ctx, messages, images)
		if reason == "" {
			s.remember(digest, size, messages, s.messages-count, s.system[system:], images[before:])
		}
		release()
		if reason != "" {
			return nil, outcome, reason
		}
	}
	return images, wire.StartOutcomeAccepted, ""
}

// remember keeps what checking one list learned from its bytes.
func (s *chat3StoredSource) remember(digest string, size int, messages []wire.ChatMessage, count int, system []storedSystem, images []wire.Message) {
	if s.remembered == nil {
		return
	}
	c := &checkedList{size: size, messages: count, system: slices.Clone(system), images: slices.Clone(images), texts: listTexts(messages)}
	c.assistants, c.sealed = chat3SealCounts(messages)
	for i := range c.system {
		c.system[i].message -= s.messages - count
	}
	for _, message := range messages {
		for _, part := range message.Parts {
			if part.Digest != "" && part.Kind != wire.PartKindImage {
				c.parts = append(c.parts, message)
				break
			}
		}
	}
	c.bytes = checkedListBytes(c)
	s.remembered.Put(digest, c, c.bytes)
}

// checkRemembered uses a list an earlier check read: this caller's right to
// the list and to its stored part texts is decided again, and nothing is
// decoded.
func (s *chat3StoredSource) checkRemembered(ctx context.Context, digest string, c *checkedList, held, joinable bool, images []wire.Message) ([]wire.Message, wire.StartOutcome, string) {
	if joinable {
		return nil, wire.StartOutcomeInvalid, "message_lists"
	}
	// The store's hold answered for this caller; without one, opening the
	// list decides it.
	if !held {
		r, outcome, reason := s.openText(ctx, digest)
		if reason != "" {
			return nil, outcome, reason
		}
		//unchecked: opened to decide this caller's right; nothing is read
		r.Close()
	}
	if s.hold != nil {
		s.hold(c.texts)
	}
	for _, message := range c.parts {
		if outcome, reason := s.checkParts(ctx, message); reason != "" {
			return nil, outcome, reason
		}
	}
	for _, text := range c.system {
		text.message += s.messages
		s.system = append(s.system, text)
	}
	s.messages += c.messages
	s.countSeals(c.assistants, c.sealed)
	return append(images, c.images...), wire.StartOutcomeAccepted, ""
}

// checkList checks one decoded list's messages and adds the pictures they
// carry to images.
func (s *chat3StoredSource) checkList(ctx context.Context, messages []wire.ChatMessage, images []wire.Message) ([]wire.Message, wire.StartOutcome, string) {
	for at, message := range messages {
		if reason := validateChat3Message(message); reason != "" {
			return nil, wire.StartOutcomeInvalid, reason
		}
		if outcome, reason := s.checkParts(ctx, message); reason != "" {
			return nil, outcome, reason
		}
		legacy := chat3LegacyMessage(message)
		if reason := validateMessage(legacy, true); reason != "" {
			return nil, wire.StartOutcomeInvalid, reason
		}
		if legacy.Role == wire.RoleSystem {
			for j, part := range legacy.Parts {
				text := storedSystem{message: s.messages + at, part: j}
				switch {
				case part.Kind != wire.PartKindText:
					continue
				case part.Digest != "":
					text.text = chat3StoredText(part.Digest)
				default:
					text.text = part.Text
				}
				s.system = append(s.system, text)
			}
		}
		var pictures wire.Message
		for _, part := range legacy.Parts {
			if part.Kind == wire.PartKindImage {
				pictures.Role, pictures.Parts = legacy.Role, append(pictures.Parts, part)
			}
		}
		if len(pictures.Parts) > 0 {
			images = append(images, pictures)
		}
	}
	s.messages += len(messages)
	s.countSeals(chat3SealCounts(messages))
	return images, wire.StartOutcomeAccepted, ""
}

// countSeals adds one list's seal counts to the request's.
func (s *chat3StoredSource) countSeals(assistants int, sealed map[string]int) {
	s.assistants += assistants
	for origin, n := range sealed {
		if s.sealed == nil {
			s.sealed = map[string]int{}
		}
		s.sealed[origin] += n
	}
}

type chat3StoredKey struct{}

// withChat3Stored carries a request's stored lists to the upstream encoder.
func withChat3Stored(ctx context.Context, s *chat3StoredSource) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, chat3StoredKey{}, s)
}

// chat3StoredRun is a body's messages: the stored lists' messages, oldest
// first, then the inline ones as projected. The encoder reads each list again
// as it writes it, one list at a time.
type chat3StoredRun struct {
	ctx     context.Context
	source  *chat3StoredSource
	origin  string
	images  map[string][]byte
	audit   func(chat3ReplayAudit)
	project func(origin string, i int, message wire.Message, chat *wire.ChatMessage, images map[string][]byte, audit func(chat3ReplayAudit)) []map[string]any
	inline  []map[string]any
	// cache is the request's cache marks, by travel order.
	cache anthropicCacheControls
}

// storedSystem is one text part of a stored system message, and its place:
// the message's in travel order and the part's in the message.
type storedSystem struct {
	message, part int
	text          any
	// texts are the places of the text parts of a system message past one
	// frame, whose text stays in its list.
	texts []int
}

// chat3Listed is how many listed messages come ahead of the inline ones,
// once the request's lists are checked.
func chat3Listed(ctx context.Context) int {
	if source, _ := ctx.Value(chat3StoredKey{}).(*chat3StoredSource); source != nil {
		return source.messages
	}
	return 0
}

// chat3UseStored puts the stored lists ahead of body's inline messages.
func chat3UseStored(ctx context.Context, origin string, body map[string]any, images map[string][]byte, cache anthropicCacheControls) {
	source, _ := ctx.Value(chat3StoredKey{}).(*chat3StoredSource)
	if source == nil {
		return
	}
	inline, _ := body["messages"].([]map[string]any)
	input, _ := ctx.Value(chat3ReplayContextKey{}).(chat3ReplayInput)
	input.withhold = chat3WithholdsThoughts(ctx, origin, input.messages)
	project := func(origin string, at int, message wire.Message, chat *wire.ChatMessage, images map[string][]byte, audit func(chat3ReplayAudit)) []map[string]any {
		return chat3ProjectReplayed(origin, at, at, message, input.unreplayed(at, chat), images, audit, cache)
	}
	body["messages"] = &chat3StoredRun{ctx: ctx, source: source, origin: origin, images: images, audit: input.audit,
		project: project, inline: inline, cache: cache}
}

func (run *chat3StoredRun) write(out *bufio.Writer, write func(any) error, at encodeAt) error {
	out.WriteByte('[')
	first := true
	audited := false
	audit := run.audit
	if audit != nil || at.counter != nil {
		audit = func(a chat3ReplayAudit) {
			audited = true
			if run.audit != nil {
				run.audit(a)
			}
		}
	}
	entries := 0
	next := func() {
		entries++
		if !first {
			out.WriteByte(',')
		}
		first = false
	}
	item := func(message map[string]any) error {
		next()
		return write(message)
	}
	index := 0
	for _, digest := range run.source.lists {
		key := listLengthKey(digest, run.origin, !first)
		known, remembered := run.source.lengths.Get(key)
		// A list with a cache mark writes longer than its remembered length.
		if remembered && run.cache.marksIn(index, index+known.messages) {
			remembered = false
		}
		if remembered && at.counter != nil {
			// The counting pass takes the list's length as remembered; the
			// body pass writes it and checks the two agree.
			*at.counter += countingWriter(known.bytes)
			if known.entries > 0 {
				first = false
			}
			index += known.messages
			continue
		}
		messages, _, release, _, reason := run.source.list(run.ctx, digest, decodeChatMessageList)
		if reason == listPastFrame {
			// The list's one message goes part by part as it is read.
			start, wrote := at.pos(), entries
			audited = false
			pictures, err := run.writePastFrame(out, write, next, index, digest, run.cache, audit)
			if err != nil {
				return err
			}
			index++
			got := listLength{bytes: at.pos() - start, messages: 1, entries: entries - wrote}
			switch {
			case remembered && got != known:
				run.source.lengths.Forget(key)
				return errStoredLengthChanged
			case !remembered && at.counter != nil && !pictures && !audited && !run.cache.marksIn(index-1, index):
				run.source.lengths.Put(key, got, listLengthBytes(key))
			}
			continue
		}
		switch reason {
		case "":
		case requestBusyReason:
			return errStoredBusy
		default:
			return errStoredChanged
		}
		start, wrote, pictures := at.pos(), entries, false
		audited = false
		for i := range messages {
			pictures = pictures || chat3HasPicture(&messages[i])
			for _, projected := range run.project(run.origin, index, chat3LegacyMessage(messages[i]), &messages[i], run.images, audit) {
				if err := item(projected); err != nil {
					release()
					return err
				}
			}
			index++
		}
		release()
		got := listLength{bytes: at.pos() - start, messages: len(messages), entries: entries - wrote}
		switch {
		case remembered && got != known:
			// The length the counting pass declared is not what this list
			// wrote: the body ends here rather than pass as whole.
			run.source.lengths.Forget(key)
			return errStoredLengthChanged
		case !remembered && at.counter != nil && !pictures && !audited && !run.cache.marksIn(index-len(messages), index):
			run.source.lengths.Put(key, got, listLengthBytes(key))
		}
	}
	for _, message := range run.inline {
		if err := item(message); err != nil {
			return err
		}
	}
	out.WriteByte(']')
	return nil
}

// chat3HasPicture reports a message with a picture part, whose encoding
// depends on the request's pictures as well as on the list.
func chat3HasPicture(m *wire.ChatMessage) bool {
	for _, part := range m.Parts {
		if part.Kind == wire.PartKindImage {
			return true
		}
	}
	return false
}

// checkStored checks the run's stored lists (chat3StoredSource.check) and
// returns req with the stored messages' image parts ahead of its own, the
// request whose images are resolved and named.
func (run *chat3Run) checkStored(ctx context.Context, req wire.Request) (wire.Request, wire.StartOutcome, string) {
	if run == nil || run.stored == nil {
		return req, wire.StartOutcomeAccepted, ""
	}
	for _, message := range run.request.Content.Messages {
		if outcome, reason := run.stored.checkParts(ctx, message); reason != "" {
			return req, outcome, reason
		}
	}
	images, outcome, reason := run.stored.check(ctx)
	if reason != "" {
		return req, outcome, reason
	}
	if outcome, reason := run.readToolLists(ctx); reason != "" {
		return req, outcome, reason
	}
	if outcome, reason := run.checkTools(); reason != "" {
		run.releaseTools()
		return req, outcome, reason
	}
	if len(images) > 0 {
		req.Messages = append(images, req.Messages...)
	}
	return req, wire.StartOutcomeAccepted, ""
}

// chat3NamedText is the stored text a request names: its message lists, its
// parts by digest, and once checked the part texts its lists name. The
// operation names them until it ends, and the store keeps them that long.
func chat3NamedText(request wire.RequestV4, checked *chat3StoredSource) []string {
	named := append(slices.Clone(request.Content.MessageLists), request.Content.ToolLists...)
	if checked != nil {
		named = append(named, checked.texts...)
	}
	for _, message := range request.Content.Messages {
		for _, part := range message.Parts {
			if part.Digest != "" && part.Kind != wire.PartKindImage {
				named = append(named, part.Digest)
			}
		}
	}
	return named
}

// chat3PutStoredSystem puts the stored system messages' text ahead of the
// request's own in a body that carries system text apart from the messages.
// A stored system text with a cache mark carries it as its own block.
func chat3PutStoredSystem(ctx context.Context, body map[string]any, cache anthropicCacheControls) {
	source, _ := ctx.Value(chat3StoredKey{}).(*chat3StoredSource)
	if source == nil || len(source.system) == 0 {
		return
	}
	texts := make([]any, 0, len(source.system)+1)
	blocks := make([]any, 0, len(source.system)+1)
	marked := false
	for _, text := range source.system {
		texts = append(texts, text.text)
		if list, ok := text.text.(chat3StoredSystemList); ok {
			// A system message past one frame: one block per text part,
			// written from the list, each with its own mark.
			marks := cache.Messages[text.message]
			for _, part := range text.texts {
				marked = marked || marks[part] != nil
			}
			blocks = append(blocks, chat3StoredSystemBlocks{ctx: ctx, source: source, digest: string(list), marks: marks})
			continue
		}
		block := map[string]any{"type": "text", "text": text.text}
		if marker := cache.Messages[text.message][text.part]; marker != nil {
			block["cache_control"] = marker
			marked = true
		}
		blocks = append(blocks, block)
	}
	switch own := body["system"].(type) {
	case []map[string]any:
		for _, block := range own {
			blocks = append(blocks, block)
		}
		body["system"] = blocks
	case nil:
		if marked {
			body["system"] = blocks
		} else {
			body["system"] = joinedText(texts)
		}
	default:
		if marked {
			body["system"] = append(blocks, map[string]any{"type": "text", "text": own})
		} else {
			body["system"] = joinedText(append(texts, own))
		}
	}
}

// storedListBuffers hold one stored list and one byte more each, so that
// reading a list grows no buffer and a list past one frame shows.
var storedListBuffers = sync.Pool{New: func() any {
	buffer := make([]byte, storedListMax+1)
	return &buffer
}}

// readAtMost reads r into buffer until r ends or buffer is full.
func readAtMost(r io.Reader, buffer []byte) ([]byte, error) {
	n := 0
	for n < len(buffer) {
		read, err := r.Read(buffer[n:])
		n += read
		if err == io.EOF {
			return buffer[:n], nil
		}
		if err != nil {
			return nil, err
		}
	}
	return buffer[:n], nil
}
