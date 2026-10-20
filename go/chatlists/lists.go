// Package chatlists cuts a chat@4 request into stored tool lists, message
// lists and stored parts as its messages arrive. A request past one frame is cut in one order:
//  1. a part that alone passes one frame goes by digest;
//  2. the tools go into tool lists, greedily;
//  3. earlier messages go into message lists, greedily;
//  4. a message that still passes one frame is a list of its own, the
//     newest one included.
//
// A list closes when the next item would take its encoding past one frame.
// The Go library, the runtime's gateway, message-lists.js and
// chat_store.hpp cut the same lists, so a chat's earlier turns keep their
// digests whichever of them sent it.
package chatlists

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"unicode/utf16"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

const (
	listOverhead  = 2 // "[" and "]"
	entryOverhead = 1 // ","
	// inlineMessages and inlineTools are the most messages and tools
	// ChatContentV4 takes inline; more travel as lists.
	inlineMessages = 65536
	inlineTools    = 4096
)

// ErrCannotTravel is a request that cannot travel: the store lacks room or
// right, or the inline remainder still exceeds one frame. A caller reports it
// as the host's context overflow.
var ErrCannotTravel = errors.New("OpenAbstractions: this chat request cannot travel")

// CannotTravel is ErrCannotTravel for why, wrapping cause when there is one.
func CannotTravel(why string, cause error) error {
	if cause != nil {
		return fmt.Errorf("%w (%s): %w", ErrCannotTravel, why, cause)
	}
	return fmt.Errorf("%w (%s)", ErrCannotTravel, why)
}

// Piece is one object a request names by digest: a closed message list or a
// part stored on its own. Open gives its bytes when they are stored.
type Piece struct {
	Digest string
	Size   int
	Open   func() (io.ReaderAt, error)
}

// encoded runs a generated encoder, answering its refusal as an error.
func encoded(f func() []byte) (out []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			if e, ok := p.(*wire.Refusal); ok {
				err = e
				return
			}
			panic(p)
		}
	}()
	return f(), nil
}

// RequestSize is the length of r's encoding.
func RequestSize(r *wire.RequestV4) (int, error) {
	b, err := encoded(func() []byte { return wire.EncodeRequestV4At(r, 0) })
	return len(b), err
}

func messageEncoding(m *wire.ChatMessage) ([]byte, error) {
	return encoded(func() []byte { return wire.EncodeChatMessageAt(m, 1) })
}

func digestOf(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// TextBytes is a lower bound on the length of r's encoding.
func TextBytes(r *wire.RequestV4) int {
	n := 0
	for _, m := range r.Content.Messages {
		for _, p := range m.Parts {
			n += len(p.Text) + len(p.Arguments)
		}
	}
	for _, t := range r.Content.Tools {
		n += len(t.Description) + len(t.Parameters)
	}
	return n
}

// item is one message as it travels and its encoded size.
type item struct {
	message wire.ChatMessage
	size    int
}

// utf16Len is a text's length in UTF-16 units, the length the JavaScript
// cutter orders parts by.
func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		n += utf16.RuneLen(r)
	}
	return n
}

// storeLargeParts returns message with each text, tool result and tool call
// argument part that alone passes one frame stored on its own, largest first,
// until the message fits room. Smaller parts stay inline: a message that
// still passes room travels as a list of its own.
func storeLargeParts(m wire.ChatMessage, room, frame int, pieces map[string]Piece) (item, error) {
	b, err := messageEncoding(&m)
	if err != nil {
		return item{}, err
	}
	if len(b) <= room {
		return item{message: m, size: len(b)}, nil
	}
	parts := append([]wire.ChatInputPart(nil), m.Parts...)
	order := []int{}
	for i, p := range parts {
		if p.Kind == wire.PartKindText || p.Kind == wire.PartKindToolCall || p.Kind == wire.PartKindToolResult {
			order = append(order, i)
		}
	}
	length := func(p wire.ChatInputPart) int { return max(utf16Len(p.Text), utf16Len(p.Arguments)) }
	sort.SliceStable(order, func(a, b int) bool { return length(parts[order[a]]) > length(parts[order[b]]) })
	next := m
	for _, i := range order {
		if len(b) <= frame {
			break
		}
		field := &parts[i].Text
		if parts[i].Kind == wire.PartKindToolCall {
			field = &parts[i].Arguments
		}
		if *field == "" {
			continue
		}
		text := *field
		if len(text) <= frame {
			break
		}
		digest := digestOf([]byte(text))
		pieces[digest] = Piece{Digest: digest, Size: len(text), Open: func() (io.ReaderAt, error) { return strings.NewReader(text), nil }}
		*field = ""
		parts[i].Digest = digest
		next = m
		next.Parts = parts
		if b, err = messageEncoding(&next); err != nil {
			return item{}, err
		}
		if len(b) <= room {
			return item{message: next, size: len(b)}, nil
		}
	}
	return item{message: next, size: len(b)}, nil
}

// toolLists cuts tools into stored tool lists, greedily from the first: a
// list closes when the next tool would take it past one frame, and a tool
// that alone passes one frame is a list of its own.
func toolLists(tools []wire.ChatTool, frame int, keep func(Piece) error) ([]string, int, error) {
	var digests []string
	listed := 0
	var run [][]byte
	size := listOverhead - entryOverhead
	closeRun := func() error {
		if len(run) == 0 {
			return nil
		}
		b := joinList(run)
		p := Piece{Digest: digestOf(b), Size: len(b), Open: func() (io.ReaderAt, error) { return bytes.NewReader(b), nil }}
		if err := keep(p); err != nil {
			return err
		}
		digests = append(digests, p.Digest)
		listed += len(run)
		run, size = nil, listOverhead-entryOverhead
		return nil
	}
	for i := range tools {
		b, err := encoded(func() []byte { return wire.EncodeChatToolAt(&tools[i], 1) })
		if err != nil {
			return nil, 0, err
		}
		if len(run) > 0 && size+len(b)+entryOverhead > frame {
			if err := closeRun(); err != nil {
				return nil, 0, err
			}
		}
		run = append(run, b)
		size += len(b) + entryOverhead
	}
	err := closeRun()
	return digests, listed, err
}

// joinList is '[', each encoding joined by ',', ']'.
func joinList(items [][]byte) []byte {
	var b bytes.Buffer
	b.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(item)
	}
	b.WriteByte(']')
	return b.Bytes()
}

// listPiece is the stored list of items: '[', each message's encoding at
// depth 1 joined by ',', ']'. Its digest is computed now; its bytes are
// encoded again only if the store lacks them.
func listPiece(items []item) (Piece, error) {
	encode := func() ([]byte, error) {
		var b bytes.Buffer
		b.WriteByte('[')
		for i := range items {
			if i > 0 {
				b.WriteByte(',')
			}
			m, err := messageEncoding(&items[i].message)
			if err != nil {
				return nil, err
			}
			b.Write(m)
		}
		b.WriteByte(']')
		return b.Bytes(), nil
	}
	b, err := encode()
	if err != nil {
		return Piece{}, err
	}
	return Piece{Digest: digestOf(b), Size: len(b), Open: func() (io.ReaderAt, error) {
		b, err := encode()
		return bytes.NewReader(b), err
	}}, nil
}

func listSize(items []item) int {
	n := listOverhead - entryOverhead
	for _, it := range items {
		n += it.size + entryOverhead
	}
	return n
}

// Cutter cuts a chat into stored message lists as its messages arrive,
// oldest first. A list closes when the next message would take its encoding
// past one frame. The cutter holds the first closed list, for messages a
// caller puts in front at the end, the newest closed list, which the inline
// tail may still join, and the open run; every other list goes to keep as
// it closes. A part too large for its message goes to keep as well.
type Cutter struct {
	frame int
	keep  func(Piece) error
	lists []cutList
	run   []item
	size  int // the open run's list encoding
	// newest is the latest message: it travels inline, and the run takes
	// it only when another message follows.
	newest *item
	// parted is set once a part went by digest: the request passed one
	// frame, whatever its rest now measures.
	parted bool
	// given counts the messages and parts the cutter took.
	given, givenParts int
}

func partsOf(items []item) int {
	n := 0
	for _, it := range items {
		n += len(it.message.Parts)
	}
	return n
}

// cutList is one closed list: its items while the cutter may still change
// it, then only its digest.
type cutList struct {
	items  []item
	digest string
	// messages and parts count what the list holds, once it is finished.
	messages, parts int
}

// NewCutter cuts lists of at most frame bytes and gives each finished
// piece to keep.
func NewCutter(frame int, keep func(Piece) error) *Cutter {
	return &Cutter{frame: frame, keep: keep, size: listOverhead}
}

func (c *Cutter) room() int { return c.frame - listOverhead - entryOverhead }

// item is m as it travels in a list; each part storeLargeParts sets aside
// goes to keep.
func (c *Cutter) item(m wire.ChatMessage) (item, error) {
	parts := map[string]Piece{}
	it, err := storeLargeParts(m, c.room(), c.frame, parts)
	if err != nil {
		return it, err
	}
	for _, p := range parts {
		c.parted = true
		if err := c.keep(p); err != nil {
			return it, err
		}
	}
	return it, nil
}

// Add takes the chat's next message.
func (c *Cutter) Add(m wire.ChatMessage) error {
	c.given, c.givenParts = c.given+1, c.givenParts+len(m.Parts)
	it, err := c.item(m)
	if err != nil {
		return err
	}
	if c.newest != nil {
		if err := c.push(*c.newest); err != nil {
			return err
		}
	}
	c.newest = &it
	return nil
}

// push adds an item to the open run, closing the run first when the item
// would take it past one frame.
func (c *Cutter) push(it item) error {
	if len(c.run) > 0 && c.size+it.size+entryOverhead > c.frame {
		if err := c.close(c.run); err != nil {
			return err
		}
		c.run, c.size = nil, listOverhead
	}
	c.run = append(c.run, it)
	c.size += it.size + entryOverhead
	return nil
}

// close appends a closed list. The list before it is final unless it is the
// first, and goes to keep.
func (c *Cutter) close(items []item) error {
	if n := len(c.lists); n >= 2 {
		if err := c.finish(&c.lists[n-1]); err != nil {
			return err
		}
	}
	c.lists = append(c.lists, cutList{items: items})
	return nil
}

// finish encodes a held list, gives it to keep and keeps its digest only.
func (c *Cutter) finish(l *cutList) error {
	if l.items == nil {
		return nil
	}
	p, err := listPiece(l.items)
	if err != nil {
		return err
	}
	if err := c.keep(p); err != nil {
		return err
	}
	l.messages, l.parts = len(l.items), partsOf(l.items)
	l.items, l.digest = nil, p.Digest
	return nil
}

// Finish is head as it travels: front first, then the stored lists, then the
// inline tail. head carries the tools and options; its own messages are
// ignored. Past one frame its tools travel as tool lists. Every list still
// held goes to keep.
func (c *Cutter) Finish(front []wire.ChatMessage, head wire.RequestV4) (wire.RequestV4, error) {
	r := head
	r.Content.MessageLists, r.Content.ToolLists = nil, nil
	if len(front) > 0 {
		if err := c.putInFront(front); err != nil {
			return r, err
		}
	}
	if c.newest == nil {
		r.Content.Messages = nil
		if len(c.lists) == 0 && len(c.run) == 0 {
			return r, nil
		}
		return r, CannotTravel("no newest message", nil)
	}
	newest := *c.newest
	run := c.run
	inline := append(append([]item(nil), run...), newest)
	if len(c.lists) == 0 && !c.parted && len(inline) <= inlineMessages && len(r.Content.Tools) <= inlineTools {
		whole := r
		whole.Content.Messages = messagesOf(inline)
		if n, err := RequestSize(&whole); err == nil && n <= c.frame {
			return whole, nil
		}
	}
	if tools := len(r.Content.Tools); tools > 0 {
		lists, listed, err := toolLists(r.Content.Tools, c.frame, c.keep)
		if err != nil {
			return r, err
		}
		if listed != tools {
			return r, CannotTravel(fmt.Sprintf("the cut lost tools: %d given, %d listed", tools, listed), nil)
		}
		r.Content.Tools, r.Content.ToolLists = nil, lists
	}
	probe := r
	probe.Content.Messages = []wire.ChatMessage{newest.message}
	fixed, err := RequestSize(&probe)
	if err != nil {
		return r, err
	}
	if fixed-newest.size > c.frame {
		return r, CannotTravel("options exceed a frame", nil)
	}
	inlineSize := func(list []item) int {
		n := fixed - newest.size
		for _, it := range list {
			n += it.size + entryOverhead
		}
		return n
	}
	if len(run) > 0 && inlineSize(inline) > c.frame {
		cut := 0
		for cut < len(run) && inlineSize(inline[cut+1:]) > c.frame {
			cut++
		}
		cut = min(cut+1, len(run))
		if err := c.close(append([]item(nil), run[:cut]...)); err != nil {
			return r, err
		}
		inline = inline[cut:]
	}
	// Inline messages sit deeper in the request than in a list; while the
	// request still exceeds a frame, its oldest inline message is stored
	// too, joining the newest list while that list still fits one frame,
	// so no two neighbouring lists fit one frame together.
	for {
		sent := r
		sent.Content.Messages = messagesOf(inline)
		sent.Content.MessageLists = make([]string, len(c.lists))
		for i := range sent.Content.MessageLists {
			sent.Content.MessageLists[i] = digestShape
		}
		n, err := RequestSize(&sent)
		if err != nil {
			return r, err
		}
		if n <= c.frame {
			messages, parts := len(inline), partsOf(inline)
			for i := range c.lists {
				if err := c.finish(&c.lists[i]); err != nil {
					return r, err
				}
				sent.Content.MessageLists[i] = c.lists[i].digest
				messages, parts = messages+c.lists[i].messages, parts+c.lists[i].parts
			}
			// Every message and part given travels, listed or inline.
			if messages != c.given || parts != c.givenParts {
				return r, CannotTravel(fmt.Sprintf("the cut lost content: %d messages and %d parts given, %d and %d sent", c.given, c.givenParts, messages, parts), nil)
			}
			return sent, nil
		}
		// The oldest inline message is stored; the newest one too when it
		// alone passes one frame, which leaves messages empty.
		if len(inline) == 0 {
			return r, CannotTravel("options exceed a frame", nil)
		}
		moved := inline[0]
		inline = inline[1:]
		if last := len(c.lists) - 1; last >= 0 && c.lists[last].items != nil && listSize(c.lists[last].items)+moved.size+entryOverhead <= c.frame {
			c.lists[last].items = append(c.lists[last].items, moved)
		} else if err := c.close([]item{moved}); err != nil {
			return r, err
		}
	}
}

// putInFront puts messages ahead of everything added: into the first list
// when they fit there together, else as lists of their own before it.
func (c *Cutter) putInFront(front []wire.ChatMessage) error {
	var items []item
	for _, m := range front {
		c.given, c.givenParts = c.given+1, c.givenParts+len(m.Parts)
		it, err := c.item(m)
		if err != nil {
			return err
		}
		items = append(items, it)
	}
	if len(c.lists) == 0 {
		// Nothing closed yet: the run is cut again from the front.
		rest := c.run
		if c.newest != nil {
			rest = append(append([]item(nil), rest...), *c.newest)
		}
		c.run, c.size, c.newest = nil, listOverhead, nil
		for _, it := range append(items, rest...) {
			if c.newest != nil {
				if err := c.push(*c.newest); err != nil {
					return err
				}
			}
			next := it
			c.newest = &next
		}
		return nil
	}
	first := c.lists[0].items
	if listSize(append(append([]item(nil), items...), first...)) <= c.frame {
		c.lists[0].items = append(items, first...)
		return nil
	}
	// The front goes as lists of its own; with the first list they exceed
	// one frame, as neighbouring lists must.
	var lists []cutList
	var run []item
	size := listOverhead
	for _, it := range items {
		if size+it.size+entryOverhead > c.frame && run != nil {
			lists = append(lists, cutList{items: run})
			run, size = nil, listOverhead
		}
		run = append(run, it)
		size += it.size + entryOverhead
	}
	lists = append(lists, cutList{items: run})
	c.lists = append(lists, c.lists...)
	return nil
}

// digestShape stands for a list's digest while the request is measured.
var digestShape = "sha256:" + strings.Repeat("0", 64)

func messagesOf(items []item) []wire.ChatMessage {
	out := make([]wire.ChatMessage, len(items))
	for i, it := range items {
		out[i] = it.message
	}
	return out
}
