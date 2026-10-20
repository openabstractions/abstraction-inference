package gateway

// A chat body read as it arrives. The
// window walks the body with a JSON reader and converts one message at a
// time. With a stage (Config.StageInput), older messages go into stored
// message lists as each list closes, and a picture or a long text is stored
// while its JSON string is still being read. The window then holds the open
// list, the first and newest closed lists and one message.
//
// A chat that fits one frame stores nothing and asks nothing new. The store
// admits an input profile before its first byte is stored, inside the hold
// that waits for a first-use question. Every stored input is held for the
// request until its handler ends; Start takes its own hold on what it names.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/openabstractions/abstraction-facade/go-core/jsonstream"
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatlists"
)

// InputStage stores one request input as the window reads it. Its digest
// is known when it is committed.
type InputStage interface {
	io.Writer
	// Commit names what was written by its digest for the stage's subject.
	// The object is held until release runs.
	Commit(ctx context.Context) (digest string, release func(), outcome inference.ContentOutcome)
	// Discard drops what was written.
	Discard()
}

// ErrStoreRefused marks a store failure that trying the same request again
// does not change, such as a full disk or a program's full text table. The
// window answers it with its own words, as an error a client does not retry
// and never as a chat too long. A stage's Write may return it; a stage whose
// Commit answers other than resolved names it through Refused.
var ErrStoreRefused = errors.New("the content store refused this chat")

// storeRefusal is the optional InputStage method behind ErrStoreRefused at
// Commit: the error when the store refused for good, else nil.
type storeRefusal interface{ Refused() error }

// InputStager opens a stage for one input of subject. profile is the input's
// kind, inputText or inputPicture, and head a picture's first bytes. The
// store admits the input for subject before anything is written; a
// forbidden outcome admits first-use questions on ctx as a content write
// does, and reason names why it was refused.
type InputStager func(ctx context.Context, subject inference.Subject, profile string, head []byte) (stage InputStage, outcome inference.ContentOutcome, reason string)

// The input profiles a chat body stores.
const (
	inputText    = "text"
	inputPicture = "image"
)

// chatFrame is the largest piece the window holds of a staged chat body: one
// IPC frame, as every hop holds.
const chatFrame = int(listen.DefaultMaxFrame)

// chatDrainBytes bounds what the window reads of a body after it decided to
// refuse it: twice the body bound the window had before it read bodies as
// they arrive.
const chatDrainBytes = 2 * maxChatBodyBytes

// chatDialect is what the reader needs of one API dialect's messages. Paths
// are inside one message.
type chatDialect struct {
	// picture reports the form of a picture a string at path holds, or
	// none.
	picture func(path []jsonstream.Step) pictureForm
	// text reports a string at path whose text may travel as a stored part.
	text func(path []jsonstream.Step) bool
	// messages is the top key of the messages, "" for a body without
	// them; exact matches it as written, else as encoding/json folds it.
	messages string
	exact    bool
	// echo is true on the route whose turns get the window's reasoning
	// seals back.
	echo bool
	// topPicture and topText are picture and text for strings outside the
	// messages; nil for none.
	topPicture func(path []jsonstream.Step) pictureForm
	topText    func(path []jsonstream.Step) bool
	// decode reads one message's JSON as the request's decode reads it;
	// its error is the request's type error.
	decode func(raw json.RawMessage) (any, error)
	// convert is one decoded message as chat messages; it may note what
	// the route keeps of the message in c.
	convert func(c *chatRead, m any) ([]wire.ChatMessage, error)
}

// pictureForm is how a string holds a picture.
type pictureForm int

const (
	notPicture pictureForm = iota
	// pictureBase64 is bare base64, pictureURL a data URL, and pictureEither
	// a data URL when the string starts as one and base64 otherwise.
	pictureBase64
	pictureURL
	pictureEither
)

// named reports whether key names field in the dialect's matching.
func (dia chatDialect) named(key, field string) bool {
	if field == "" {
		return false
	}
	if dia.exact {
		return key == field
	}
	return jsonFold(key) == jsonFold(field)
}

// keys is path as the dialect matches names: folded, as encoding/json
// matches a field, unless the dialect matches names as written.
func (dia chatDialect) keys(path []jsonstream.Step) []jsonstream.Step {
	if dia.exact {
		// A key written as the folded mark matches nothing.
		for i, s := range path {
			if s.InKey && strings.HasPrefix(s.Key, foldedKey) {
				path = slices.Clone(path)
				path[i].Key = "\x01" + s.Key
			}
		}
		return path
	}
	folded := make([]jsonstream.Step, len(path))
	for i, s := range path {
		if s.InKey {
			s.Key = foldedKey + jsonFold(s.Key)
		}
		folded[i] = s
	}
	return folded
}

// foldedKey marks a key keys folded.
const foldedKey = "\x00"

// pathIs reports whether path is the steps given: a string is an object key
// and an int any array index. A key keys folded matches folded.
func pathIs(path []jsonstream.Step, steps ...any) bool {
	if len(path) != len(steps) {
		return false
	}
	for i, s := range steps {
		switch v := s.(type) {
		case string:
			if !path[i].InKey || path[i].Key != v && path[i].Key != foldedKey+jsonFold(v) {
				return false
			}
		case int:
			if path[i].InKey {
				return false
			}
		}
	}
	return true
}

// chatRead is one chat body as the window read it.
type chatRead struct {
	w  *Window
	rw http.ResponseWriter
	r  *http.Request
	b  Bound
	// ctx is the request's one routed context: every stage and commit of
	// the request decides under it, sharing one reading of the caller's
	// program file (inference.WithPeer). It ends with the request.
	ctx  context.Context
	d    *jsonstream.Reader
	body *pacedBody
	dia  chatDialect
	// top is the body's top members in order, each repeated key again;
	// fields is each key's last value, a messages array standing as [].
	top    []topMember
	fields map[string]json.RawMessage
	// fieldWeight is what the kept top members weigh, and taken what the
	// request counted for its caller.
	fieldWeight, taken int64
	// heldErr is the caller's share refusing what the body holds.
	heldErr error
	// open is the stages not yet committed or discarded.
	open      map[*openStage]struct{}
	notObject error
	// whole is the body without a stage, read whole within
	// maxChatBodyBytes as the window always read it.
	whole    json.RawMessage
	cut      *chatlists.Cutter
	images   inlineImages
	nonce    string
	staged   map[string]stagedInput
	releases []func()
	admitted map[string]bool
	// typeErr is the first message that does not decode, convertErr the
	// first that does not convert, overflow one that cannot travel.
	typeErr, convertErr, overflow error
	// stored is the store's refusal of an input, with its reason.
	stored       inference.ContentOutcome
	storedReason string
	// storeErr is the store's refusal for good (ErrStoreRefused).
	storeErr error
	// seals walks the messages for their seals as they are cut, on a
	// route that echoes them; nil on the others.
	seals   *chatSeals
	unbound bool
	failed  bool
	drained bool
	model   string
	weighed int64
	// added counts the chat messages converted; antMarks are the cache
	// markers of each, by its place among them.
	added    int
	antMarks map[int]map[int]json.RawMessage
	// served reads a served protocol's chat body messages in order.
	served servedMessages
	take   func(int64) error
}

// topMember is one top member of a body. A messages array was read as it
// arrived and keeps the first type error among its messages.
type topMember struct {
	key      string
	raw      json.RawMessage
	messages bool
	typeErr  error
}

// stagedInput is one input stored while its string was read: its part, or
// the error its bytes earned.
type stagedInput struct {
	part wire.ChatInputPart
	err  error
}

var errDrained = errors.New("gateway: the body went on past what the window reads of a refused request")

// readChat reads a chat body for b. It reports false after answering a body
// it could not read. Its caller runs release when the request ends.
func (w *Window) readChat(rw http.ResponseWriter, r *http.Request, b Bound, dia chatDialect) (*chatRead, bool) {
	var nonce [16]byte
	//unchecked: crypto/rand.Read never returns an error (Go 1.24+)
	rand.Read(nonce[:])
	c := &chatRead{w: w, rw: rw, r: r, b: b, ctx: routed(r.Context(), b), dia: dia, fields: map[string]json.RawMessage{},
		nonce: "\x00oa-staged:" + hex.EncodeToString(nonce[:]) + ":", staged: map[string]stagedInput{}, admitted: map[string]bool{}, open: map[*openStage]struct{}{},
		stored: inference.ContentResolved}
	if dia.echo && c.staging() {
		c.seals = &chatSeals{walked: true}
	}
	if !c.staging() {
		if !w.readBodyWithin(rw, r, b, &c.whole, maxChatBodyBytes) {
			return nil, false
		}
		c.notObject = json.Unmarshal(c.whole, &c.fields)
		return c, true
	}
	c.take = w.requestTaker(r, b)
	c.body = &pacedBody{from: r.Body, pace: func() { w.paceBody(rw) }}
	c.resetMessages()
	w.paceBody(rw)
	c.d = jsonstream.New(c.body)
	// A key or a number past one frame is no real request.
	c.d.MaxToken = chatFrame
	err := c.read()
	//unchecked: a writer without read deadlines has none to clear
	http.NewResponseController(rw).SetReadDeadline(time.Time{})
	if c.heldErr != nil {
		// The caller's share answers first, as it did for a whole body.
		err = c.heldErr
	} else if errors.Is(err, errDrained) && c.failed {
		// The answer is decided; the rest of the body is not read.
		c.drained, err = true, nil
		rw.Header().Set("Connection", "close")
	}
	if err != nil {
		c.release()
		c.refuseBody(err)
		return nil, false
	}
	if err := b.Recheck(); err != nil {
		c.release()
		subject := b.Subject()
		w.record(inference.Record{Rung: b.Rung(), Account: subject.Account, Program: subject.Program, Outcome: "forbidden", Reason: "binding:" + BindingWord(err)})
		rw.Header().Set("Connection", "close")
		c.answer(http.StatusForbidden, "forbidden", "the connection no longer answers for the program that opened it: "+err.Error())
		return nil, false
	}
	return c, true
}

// staging reports whether the window stores what does not fit one frame.
func (c *chatRead) staging() bool { return c.w.cfg.StageInput != nil }

// pacedBody gives each frame of a body one pace to arrive, and after a
// refusal reads a bounded rest.
type pacedBody struct {
	from   io.Reader
	pace   func()
	read   int64
	marked int64
	limit  int64
}

func (p *pacedBody) Read(b []byte) (int, error) {
	if p.limit > 0 && p.read >= p.limit {
		return 0, errDrained
	}
	n, err := p.from.Read(b)
	p.read += int64(n)
	if p.read-p.marked >= int64(chatFrame) {
		p.marked = p.read
		p.pace()
	}
	return n, err
}

// requestTaker counts n bytes of weight for b's program in place of what
// the request counted before.
func (w *Window) requestTaker(r *http.Request, b Bound) func(int64) error {
	held := requestHoldOf(r)
	if held == nil {
		held = &requestHold{}
	}
	var caller listen.RequestCaller
	if peer := b.Peer(); peer != nil {
		caller = listen.CallerOf(peer)
	}
	return func(n int64) error {
		held.keep()()
		release, err := w.cfg.Requests.Take(caller, n)
		if err == nil {
			held.release = release
		}
		return err
	}
}

// read walks the top value. Its members are matched to the request's
// fields as encoding/json matches them: a key that folds to "messages" is
// the messages, and a later one replaces an earlier one.
func (c *chatRead) read() error {
	kind, err := c.d.Kind()
	if err != nil {
		return err
	}
	if kind != '{' {
		var raw bytes.Buffer
		err := c.d.Copy(&raw, chatFrame, nil)
		if errors.Is(err, jsonstream.ErrTooLarge) {
			// A value of this kind answers as any other of it.
			raw.Reset()
			raw.WriteString(map[byte]string{'[': "[]", '"': `""`}[kind])
			if raw.Len() == 0 {
				raw.WriteString("0")
			}
		} else if err != nil {
			return err
		}
		var fields map[string]json.RawMessage
		c.notObject = json.Unmarshal(raw.Bytes(), &fields)
		return nil
	}
	return c.d.Object(func(key string) error {
		if c.dia.named(key, c.dia.messages) {
			kind, err := c.d.Kind()
			if err != nil {
				return err
			}
			// A later messages value replaces what came before.
			c.resetMessages()
			if kind == '[' {
				c.top = append(c.top, topMember{key: key, messages: true})
				c.fields[key] = json.RawMessage("[]")
				if err := c.d.Array(func(int) error { return c.message() }); err != nil {
					return err
				}
				c.top[len(c.top)-1].typeErr = c.typeErr
				return nil
			}
		}
		return c.topField(key)
	})
}

// lastMessagesErr is the type error of the body's last messages value, when
// it was an array read as it arrived.
func (c *chatRead) lastMessagesErr() error {
	for i := len(c.top) - 1; i >= 0; i-- {
		if c.dia.named(c.top[i].key, c.dia.messages) {
			return c.top[i].typeErr
		}
	}
	return nil
}

// jsonFold is a key as encoding/json compares it with a field's name.
func jsonFold(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if r < utf8.RuneSelf {
			if 'a' <= r && r <= 'z' {
				r -= 'a' - 'A'
			}
			out = append(out, r)
			continue
		}
		// The smallest rune of r's fold set.
		for {
			next := unicode.SimpleFold(r)
			if next <= r {
				r = next
				break
			}
			r = next
		}
		out = append(out, r)
	}
	return string(out)
}

// resetMessages starts the messages again.
func (c *chatRead) resetMessages() {
	c.release()
	c.images, c.typeErr, c.convertErr, c.overflow, c.weighed = inlineImages{read: c}, nil, nil, nil, 0
	c.added, c.antMarks, c.served = 0, nil, servedMessages{}
	c.cut = c.newCutter()
	if c.stored == inference.ContentResolved && !c.unbound && c.heldErr == nil {
		c.failed = false
		c.body.limit = 0
	}
}

// topField keeps one top member whole. What the kept members hold is
// counted for the caller as it grows, within the caller's share of
// request bytes.
func (c *chatRead) topField(key string) error {
	if c.heldErr != nil {
		return c.d.Skip()
	}
	var raw bytes.Buffer
	copying := jsonstream.Copying{Count: func(size int) error {
		if !c.hold(c.fieldWeight + int64(len(key)+size)) {
			return jsonstream.ErrTooLarge
		}
		return nil
	}}
	if c.dia.topPicture != nil || c.dia.topText != nil {
		copying.Strings = topStrings{c}
	}
	if c.dia.topText != nil && c.dia.topText(c.dia.keys(c.d.Path())) {
		// A text past one frame is stored as it is read; any other value
		// of this field past one frame cannot travel.
		copying.Limit = chatFrame
		copying.Over = func() { c.fail(nil, chatlists.ErrCannotTravel) }
	}
	err := c.d.CopyValue(&raw, copying)
	if errors.Is(err, jsonstream.ErrTooLarge) {
		return nil
	}
	if err != nil {
		return err
	}
	c.fieldWeight += inference.RequestWeight(raw.Bytes()) + int64(len(key)) + memberWeight
	if !c.hold(c.fieldWeight) {
		return nil
	}
	c.top = append(c.top, topMember{key: key, raw: raw.Bytes()})
	c.fields[key] = raw.Bytes()
	if c.dia.named(key, "model") {
		// A model that is no string leaves the last one, as a decode does.
		//unchecked: the request's decode answers a model that is no string
		json.Unmarshal(raw.Bytes(), &c.model)
	}
	return nil
}

// add gives messages to the cutter, each assistant turn with the reasoning
// seals kept for its calls, listed or inline.
func (c *chatRead) add(out []wire.ChatMessage) error {
	for i := range out {
		if c.seals != nil {
			c.w.echo.attachMessage(c.b.Subject(), &c.seals.sealing, &out[i])
		}
		if err := c.cut.Add(out[i]); err != nil {
			return err
		}
	}
	return nil
}

// memberWeight is what one kept top member weighs above its bytes.
const memberWeight = 512

// hold counts fields bytes of kept top members and the heaviest message
// for the caller, once together they pass what goes uncounted. Past the
// caller's share it reports false: the body is then read for its errors
// within chatDrainBytes and answered as the share says.
func (c *chatRead) hold(fields int64) bool {
	if c.heldErr != nil {
		return false
	}
	total := fields + c.weighed
	if total <= uncountedWeight || total <= c.taken {
		return true
	}
	// Counted a frame ahead, so a growing member asks once a frame.
	n := total + int64(chatFrame)
	if err := c.take(n); err != nil {
		c.heldErr = err
		c.fail(nil, nil)
		return false
	}
	c.taken = n
	return true
}

// message reads, converts and cuts one message.
func (c *chatRead) message() error {
	var raw bytes.Buffer
	err := c.d.CopyValue(&raw, jsonstream.Copying{Limit: chatFrame, Strings: chatStrings{c},
		Over: func() { c.fail(nil, chatlists.ErrCannotTravel) }})
	if errors.Is(err, jsonstream.ErrTooLarge) {
		return nil
	}
	if err != nil {
		return err
	}
	if weight := inference.RequestWeight(raw.Bytes()); weight > c.weighed {
		c.weighed = weight
		if !c.hold(c.fieldWeight) {
			return nil
		}
	}
	m, err := c.dia.decode(raw.Bytes())
	if err != nil && c.typeErr == nil {
		c.typeErr = err
	}
	if err != nil || c.failed {
		c.fail(nil, nil)
		return nil
	}
	out, err := c.dia.convert(c, m)
	if err == nil {
		err = c.resolve(out)
	}
	if err != nil {
		c.fail(err, nil)
		return nil
	}
	c.added += len(out)
	if err := c.add(out); err != nil {
		c.fail(nil, err)
	}
	return nil
}

// fail records the first error of its kind. What was stored is given up,
// and the rest of the body is read, within chatDrainBytes, for the errors it
// may carry ahead of these.
func (c *chatRead) fail(convertErr, overflow error) {
	if convertErr != nil && c.convertErr == nil && c.overflow == nil {
		c.convertErr = convertErr
	}
	if overflow != nil && c.overflow == nil && c.convertErr == nil {
		if !errors.Is(overflow, chatlists.ErrCannotTravel) {
			overflow = fmt.Errorf("%w: %w", chatlists.ErrCannotTravel, overflow)
		}
		c.overflow = overflow
	}
	if !c.failed {
		c.failed = true
		c.release()
		c.body.limit = c.body.read + chatDrainBytes
	}
}

// chatStrings sends a message's pictures to a stage from their first byte,
// and a text past one frame once it is known to be one.
type chatStrings struct{ c *chatRead }

func (s chatStrings) Stream(path []jsonstream.Step) (jsonstream.Sink, error) {
	return s.c.pictureSink(s.c.dia.picture(s.c.dia.keys(messagePath(path))))
}

func (s chatStrings) Large(path []jsonstream.Step) (jsonstream.Sink, error) {
	return s.c.textSink(s.c.dia.text(s.c.dia.keys(messagePath(path))))
}

// topStrings is chatStrings for the strings outside the messages.
type topStrings struct{ c *chatRead }

func (s topStrings) Stream(path []jsonstream.Step) (jsonstream.Sink, error) {
	if s.c.dia.topPicture == nil {
		return nil, nil
	}
	return s.c.pictureSink(s.c.dia.topPicture(s.c.dia.keys(path)))
}

func (s topStrings) Large(path []jsonstream.Step) (jsonstream.Sink, error) {
	return s.c.textSink(s.c.dia.topText != nil && s.c.dia.topText(s.c.dia.keys(path)))
}

// pictureSink is the sink of a picture of form, nil for none.
func (c *chatRead) pictureSink(form pictureForm) (jsonstream.Sink, error) {
	switch {
	case form == notPicture:
		return nil, nil
	case c.failed:
		return discardSink{}, nil
	}
	return &pictureSink{c: c, url: form == pictureURL, auto: form == pictureEither}, nil
}

// textSink is the sink of a long text, when text says the string is one.
func (c *chatRead) textSink(text bool) (jsonstream.Sink, error) {
	switch {
	case !text:
		return nil, nil
	case c.failed:
		return discardSink{}, nil
	}
	return &textSink{c: c}, nil
}

// messagePath is path inside the message being read.
func messagePath(path []jsonstream.Step) []jsonstream.Step {
	if len(path) < 2 {
		return nil
	}
	return path[2:]
}

// marker names one staged input in the copy of its message.
func (c *chatRead) marker(input stagedInput) string {
	name := fmt.Sprintf("%s%d", c.nonce, len(c.staged))
	c.staged[name] = input
	c.count(int64(len(name)) + memberWeight)
	return name
}

// count adds weight to what the request keeps beside its messages, within
// the caller's share (hold).
func (c *chatRead) count(weight int64) bool {
	c.fieldWeight += weight
	return c.hold(c.fieldWeight)
}

// stagedPicture is the picture a marker names, if s is one.
func (c *chatRead) stagedPicture(s string) (stagedInput, bool) {
	if c == nil || !strings.HasPrefix(s, c.nonce) {
		return stagedInput{}, false
	}
	input, ok := c.staged[s]
	return input, ok
}

// resolve turns each text that names a staged text into a part by digest.
func (c *chatRead) resolve(msgs []wire.ChatMessage) error {
	for i := range msgs {
		for j := range msgs[i].Parts {
			p := &msgs[i].Parts[j]
			for _, field := range []*string{&p.Text, &p.Arguments} {
				if !strings.Contains(*field, c.nonce) {
					continue
				}
				input, ok := c.staged[*field]
				if !ok {
					// A long text joined with others has no one digest.
					return chatlists.ErrCannotTravel
				}
				if input.err != nil {
					return input.err
				}
				*field, p.Digest = "", input.part.Digest
			}
		}
	}
	return nil
}

// stage opens a stage for one input of profile. The first stage of a
// profile is admitted inside the first-use hold.
func (c *chatRead) stage(profile string, head []byte) InputStage {
	if c.failed {
		return nil
	}
	stage, outcome, reason, bound := c.w.openInput(c.rw, c.r, c.ctx, c.b, c.model, profile, head, c.admitted[profile])
	if !bound {
		c.unbound = true
	}
	if outcome != inference.ContentResolved {
		c.refuse(outcome, reason)
		return nil
	}
	c.admitted[profile] = true
	return c.track(stage)
}

// openInput opens a stage for one input of profile for b. A profile not yet
// admitted in this request is admitted inside the first-use hold, and the
// body waits while a question is open. bound is false when the connection
// stopped answering for its program; the outcome is then forbidden. reason
// names a refusal.
func (w *Window) openInput(rw http.ResponseWriter, r *http.Request, ctx context.Context, b Bound, model, profile string, head []byte, admitted bool) (stage InputStage, outcome inference.ContentOutcome, reason string, bound bool) {
	if err := b.Recheck(); err != nil {
		return nil, inference.ContentForbidden, "binding:" + BindingWord(err), false
	}
	if admitted {
		stage, outcome, reason := w.cfg.StageInput(ctx, b.Subject(), profile, head)
		if outcome != inference.ContentResolved {
			return nil, outcome, stageReason(reason), true
		}
		return stage, outcome, "", true
	}
	//unchecked: a writer without read deadlines has none to clear
	http.NewResponseController(rw).SetReadDeadline(time.Time{})
	defer w.paceBody(rw)
	outcome = inference.ContentUnavailable
	reason, bound = w.holdForQuestions(r, ctx, b, model, "", func(ctx context.Context) (bool, string) {
		if stage != nil {
			stage.Discard()
		}
		var reason string
		stage, outcome, reason = w.cfg.StageInput(ctx, b.Subject(), profile, head)
		return outcome == inference.ContentForbidden, stageReason(reason)
	})
	if !bound {
		outcome = inference.ContentForbidden
	}
	if outcome != inference.ContentResolved {
		if stage != nil {
			stage.Discard()
		}
		return nil, outcome, reason, bound
	}
	return stage, outcome, "", true
}

// openStage is a stage the request has open. A read that ends early
// discards it.
type openStage struct {
	InputStage
	c *chatRead
}

func (c *chatRead) track(stage InputStage) InputStage {
	s := &openStage{stage, c}
	c.open[s] = struct{}{}
	return s
}

func (s *openStage) Commit(ctx context.Context) (string, func(), inference.ContentOutcome) {
	delete(s.c.open, s)
	return s.InputStage.Commit(ctx)
}

func (s *openStage) Discard() {
	if _, open := s.c.open[s]; open {
		delete(s.c.open, s)
		s.InputStage.Discard()
	}
}

// stageReason is a stage's refusal reason, storeRefusedReason by default.
func stageReason(reason string) string {
	if reason == "" {
		return storeRefusedReason
	}
	return reason
}

// refuse keeps the store's first refusal and stops storing.
func (c *chatRead) refuse(outcome inference.ContentOutcome, reason string) {
	if c.stored == inference.ContentResolved {
		c.stored, c.storedReason = outcome, reason
	}
	c.fail(nil, nil)
}

// storeFailed is the store not taking what it was given. A refusal for
// good (ErrStoreRefused) is answered with its words, which the caller does
// not retry; any other failure as a store that did not answer, which the
// caller tries again. Neither reads as a chat too long, which the caller
// would shorten.
func (c *chatRead) storeFailed(err error) {
	log.Printf("gateway: the store did not take a chat input: %v", err)
	if errors.Is(err, ErrStoreRefused) {
		if c.storeErr == nil {
			c.storeErr = err
		}
		c.fail(nil, nil)
		return
	}
	c.refuse(inference.ContentUnavailable, storeRefusedReason)
}

// commit names a stage's bytes and holds them for the request.
func (c *chatRead) commit(stage InputStage) (string, bool) {
	digest, release, outcome := stage.Commit(c.ctx)
	if outcome != inference.ContentResolved {
		inner := stage
		if open, ok := stage.(*openStage); ok {
			inner = open.InputStage
		}
		if r, ok := inner.(storeRefusal); ok && r.Refused() != nil {
			c.storeFailed(r.Refused())
			return "", false
		}
		c.refuse(outcome, storeRefusedReason)
		return "", false
	}
	if release != nil {
		c.releases = append(c.releases, release)
		c.count(memberWeight)
	}
	return digest, true
}

// newCutter cuts lists and stores each as it closes.
func (c *chatRead) newCutter() *chatlists.Cutter {
	return chatlists.NewCutter(chatFrame, func(p chatlists.Piece) error {
		stage := c.stage(inputText, nil)
		if stage == nil {
			return chatlists.ErrCannotTravel
		}
		data, err := p.Open()
		if err == nil {
			_, err = io.Copy(stage, io.NewSectionReader(data, 0, int64(p.Size)))
		}
		if err != nil {
			stage.Discard()
			c.storeFailed(err)
			return err
		}
		digest, ok := c.commit(stage)
		if !ok {
			return chatlists.ErrCannotTravel
		}
		if digest != p.Digest {
			err := fmt.Errorf("the store named a list %s, which the window made as %s", digest, p.Digest)
			c.storeFailed(err)
			return err
		}
		return nil
	})
}

// release gives up the request's hold on what it stored and discards the
// stages still open. It may run more than once.
func (c *chatRead) release() {
	for s := range c.open {
		s.Discard()
	}
	for _, release := range c.releases {
		release()
	}
	c.releases = nil
}

// answer writes an error in the route's shape.
func (c *chatRead) answer(status int, code, message string) {
	if c.w.owns(c.r) {
		c.w.protocol().writeError(c.rw, status, message)
		return
	}
	writeError(c.rw, status, code, message)
}

// refuseBody answers a body the window could not read. The connection
// closes after the answer: the rest of the body is not read.
func (c *chatRead) refuseBody(err error) {
	c.rw.Header().Set("Connection", "close")
	switch {
	case errors.Is(err, listen.ErrRequestBusy):
		c.rw.Header().Set("Retry-After", retryAfterHeader(busyRetry))
		c.answer(http.StatusServiceUnavailable, "busy", "busy:request_bytes: the receiver did not take this request now; send it again")
	case errors.Is(err, listen.ErrFrameTooLarge), errors.Is(err, jsonstream.ErrTooLarge):
		c.writeRefusal(chatOverflow)
	case errors.Is(err, os.ErrDeadlineExceeded):
		c.answer(http.StatusRequestTimeout, "timeout", fmt.Sprintf("the request body stopped arriving: under %d MiB came within %v", chatFrame>>20, c.w.bodyPace))
	default:
		c.answer(http.StatusBadRequest, "invalid", "the request body is not a JSON object: "+err.Error())
	}
}

// decode reads the body's top fields into into as one decode of the whole
// body would, and answers the first type error in body order. Without a
// stage the messages travel in into; with one, they were decoded as they
// arrived.
func (c *chatRead) decode(into any) error {
	if !c.staging() {
		return json.Unmarshal(c.whole, into)
	}
	var first error
	keep := func(err error) {
		if first == nil && err != nil {
			first = err
		}
	}
	// Members between two messages arrays decode as one object, repeated
	// keys in body order, so the last wins as in one decode.
	var b bytes.Buffer
	flush := func() {
		if b.Len() > 0 {
			b.WriteByte('}')
			keep(json.Unmarshal(b.Bytes(), into))
			b.Reset()
		}
	}
	for _, m := range c.top {
		if m.messages {
			flush()
			keep(m.typeErr)
			continue
		}
		if b.Len() == 0 {
			b.WriteByte('{')
		} else {
			b.WriteByte(',')
		}
		//unchecked: a string always encodes
		key, _ := json.Marshal(m.key)
		b.Write(key)
		b.WriteByte(':')
		b.Write(m.raw)
	}
	flush()
	if len(c.top) == 0 {
		keep(json.Unmarshal([]byte("{}"), into))
	}
	return first
}

// finish is head as it travels: front first, then the stored lists, then
// the inline tail. head carries everything but the messages.
func (c *chatRead) finish(front []wire.ChatMessage, head wire.RequestV4) (wire.RequestV4, error) {
	// front is a route's system messages or a generate request's only
	// messages; no echoing route gives front after its messages.
	for i := range front {
		if c.seals != nil {
			c.w.echo.attachMessage(c.b.Subject(), &c.seals.sealing, &front[i])
		}
	}
	sent, err := c.cut.Finish(front, head)
	if err != nil {
		c.release()
		return head, err
	}
	return sent, nil
}

// wrapMessage is one message as the body's messages list, for a decode that
// names its fields as the whole body's decode does.
func wrapMessage(raw json.RawMessage) []byte {
	b := make([]byte, 0, len(raw)+16)
	b = append(b, `{"messages":[`...)
	b = append(b, raw...)
	return append(b, `]}`...)
}

// answerStaged answers what reading a staged body refused, in the order the
// window checks a request: a message that does not convert, one that cannot
// travel, then the store's refusal. It reports false when nothing was.
func (c *chatRead) answerStaged(model string, fields map[string]string) bool {
	switch {
	case c.convertErr != nil:
		c.writeRefusal(c.w.requestRefusal(c.b, model, c.convertErr))
	case c.storeErr != nil:
		s := c.b.Subject()
		c.w.record(inference.Record{Rung: c.b.Rung(), Account: s.Account, Program: s.Program, Model: model, Outcome: "invalid", Reason: "content:store_refused"})
		c.writeRefusal(refusal{status: http.StatusBadRequest, code: "store_refused", message: c.storeErr.Error()})
	case c.stored != inference.ContentResolved:
		answer, _ := c.w.chatRefusal(c.b, model, wire.ChatAdmission{Outcome: wire.ChatStartOutcomeForbidden, Reason: c.storedReason}, c.stored, fields)
		c.writeRefusal(answer)
	case c.overflow != nil:
		c.writeRefusal(chatOverflow)
	default:
		return false
	}
	return true
}

// writeRefusal writes answer in the route's shape.
func (c *chatRead) writeRefusal(answer refusal) {
	if c.w.owns(c.r) {
		c.w.protocol().writeRefusal(c.rw, answer)
		return
	}
	answer.write(c.rw)
}

// chatOverflow is the answer to a chat that cannot travel or that the store
// had no room for, as the window answered a body past its bound.
var chatOverflow = refusal{status: http.StatusBadRequest, code: "context_length_exceeded", message: overflowMessage(0, 0)}

// pictureSink decodes a picture's base64 into a stage as its string is read.
type pictureSink struct {
	c   *chatRead
	url bool
	// auto decides url from the string's first bytes, kept in lead.
	auto   bool
	lead   []byte
	meta   []byte
	inData bool
	quad   [4]byte
	n      int
	padded bool
	head   []byte
	out    []byte
	size   int64
	stage  InputStage
	tried  bool
	err    error
}

func (s *pictureSink) Write(p []byte) (int, error) {
	n := len(p)
	if s.err != nil || s.c.failed {
		return n, nil
	}
	if s.auto {
		take := min(5-len(s.lead), len(p))
		s.lead = append(s.lead, p[:take]...)
		if len(s.lead) < 5 {
			return n, nil
		}
		s.decide()
		p = p[take:]
	}
	s.write(p)
	return n, nil
}

// decide reads a string that starts as a data or web URL as a URL, as
// the served protocol's image reader does, and replays its first bytes.
func (s *pictureSink) decide() {
	lead := strings.ToLower(string(s.lead))
	s.auto = false
	s.url = strings.HasPrefix(lead, "data:") || strings.HasPrefix(lead, "http")
	s.write(s.lead)
}

func (s *pictureSink) write(p []byte) {
	if s.err != nil || s.c.failed {
		return
	}
	if s.url && !s.inData {
		comma := bytes.IndexByte(p, ',')
		take := p
		if comma >= 0 {
			take = p[:comma]
		}
		// Only the URL's head is kept until its comma.
		if len(s.meta) < 4096 {
			s.meta = append(s.meta, take[:min(len(take), 4096-len(s.meta))]...)
		}
		if comma < 0 {
			return
		}
		s.inData = true
		p = p[comma+1:]
	}
	for _, ch := range p {
		if ch == '\r' || ch == '\n' {
			continue
		}
		if ch == '=' {
			s.padded = true
			continue
		}
		v := base64Value(ch)
		if v < 0 || s.padded {
			s.err = errNotBase64
			return
		}
		s.quad[s.n] = byte(v)
		s.n++
		if s.n == 4 {
			s.emit(3)
			s.n = 0
		}
	}
	if len(s.out) >= 64<<10 {
		s.flush()
	}
	return
}

var errNotBase64 = errors.New("not base64")

func base64Value(c byte) int {
	switch {
	case c >= 'A' && c <= 'Z':
		return int(c - 'A')
	case c >= 'a' && c <= 'z':
		return int(c-'a') + 26
	case c >= '0' && c <= '9':
		return int(c-'0') + 52
	case c == '+':
		return 62
	case c == '/':
		return 63
	}
	return -1
}

// emit appends count bytes of the quad.
func (s *pictureSink) emit(count int) {
	q := s.quad
	b := [3]byte{q[0]<<2 | q[1]>>4, q[1]<<4 | q[2]>>2, q[2]<<6 | q[3]}
	s.out = append(s.out, b[:count]...)
}

// flush writes decoded bytes to the stage, which opens at the first byte.
// The URL's form is checked first: nothing of a URL the window refuses is
// stored.
func (s *pictureSink) flush() {
	if s.err != nil {
		// What arrives after the error is not kept.
		s.out = s.out[:0]
	}
	if len(s.out) == 0 {
		return
	}
	if !s.tried {
		s.tried = true
		head := s.out[:min(len(s.out), 512)]
		if err := s.urlForm(); err != nil {
			s.err = err
		} else if inference.InputProfileOf(head) != inference.InputImage {
			// Bytes that are no picture go unstored; the message's
			// conversion answers them, as a whole read does.
			s.err = errNotAnImage
		}
		if s.err != nil {
			s.out = s.out[:0]
			return
		}
		s.stage = s.c.stage(inputPicture, head)
	}
	if s.stage == nil {
		s.out = s.out[:0]
		return
	}
	if len(s.head) < 512 {
		s.head = append(s.head, s.out[:min(len(s.out), 512-len(s.head))]...)
	}
	if _, err := s.stage.Write(s.out); err != nil {
		s.c.storeFailed(err)
	}
	s.size += int64(len(s.out))
	s.out = s.out[:0]
}

// urlForm checks a data URL's head as dataURL does.
func (s *pictureSink) urlForm() error {
	if !s.url {
		return nil
	}
	lower := strings.ToLower(string(s.meta))
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		return errRemoteURL
	}
	if !s.inData || !strings.HasPrefix(lower, "data:") || !strings.HasSuffix(lower, ";base64") {
		return errNotDataURL
	}
	return nil
}

var (
	errRemoteURL  = errors.New("remote URL")
	errNotDataURL = errors.New("not a base64 data URL")
)

func (s *pictureSink) Close() (string, error) {
	if s.auto {
		s.decide()
	}
	if s.err == nil {
		s.err = s.urlForm()
	}
	if s.err == nil {
		switch {
		case s.n == 1:
			s.err = errNotBase64
		case s.n > 1:
			s.emit(s.n - 1)
		}
	}
	s.flush()
	input := stagedInput{err: s.err}
	switch {
	case s.c.failed:
		input.err = errors.New("the request was refused")
	case input.err != nil:
	case s.size == 0:
		input.err = errNoImage
	default:
		media := http.DetectContentType(s.head)
		switch media {
		case "image/png", "image/jpeg", "image/gif", "image/webp":
			digest, ok := s.c.commit(s.stage)
			s.stage = nil
			if !ok {
				input.err = errors.New("the store refused the picture")
				break
			}
			input.part = wire.ChatInputPart{Kind: wire.PartKindImage, Digest: digest, MediaType: media}
		default:
			input.err = errNotAnImage
		}
	}
	if s.stage != nil {
		s.stage.Discard()
	}
	return s.c.marker(input), nil
}

var (
	errNoImage    = errors.New("holds no image")
	errNotAnImage = errors.New("is not a PNG, JPEG, GIF or WebP image")
)

// pictureError is a staged picture's error as dataURL, decodeBase64 and
// inlineImages.part word it for field.
func pictureError(field string, err error) error {
	switch {
	case errors.Is(err, errRemoteURL):
		return unsupported(field + " with a remote URL")
	case errors.Is(err, errNotDataURL):
		return fmt.Errorf("%s is not a base64 data URL", field)
	case errors.Is(err, errNotBase64):
		return fmt.Errorf("%s is not base64", field)
	case errors.Is(err, errNoImage), errors.Is(err, errNotAnImage):
		return fmt.Errorf("%s %w", field, err)
	}
	return err
}

// textSink stores a long text as a part while its string is read.
type textSink struct {
	c     *chatRead
	stage InputStage
	tried bool
	err   error
}

func (s *textSink) Write(p []byte) (int, error) {
	if s.err != nil || s.c.failed {
		return len(p), nil
	}
	if !s.tried {
		s.tried = true
		if s.stage = s.c.stage(inputText, nil); s.stage == nil {
			s.err = chatlists.ErrCannotTravel
			return len(p), nil
		}
	}
	if _, err := s.stage.Write(p); err != nil {
		s.c.storeFailed(err)
	}
	return len(p), nil
}

func (s *textSink) Close() (string, error) {
	input := stagedInput{err: s.err}
	if s.c.failed {
		input.err = errors.New("the request was refused")
	}
	if input.err == nil && s.stage != nil {
		digest, ok := s.c.commit(s.stage)
		s.stage = nil
		if !ok {
			input.err = chatlists.ErrCannotTravel
		}
		input.part = wire.ChatInputPart{Digest: digest}
	}
	if s.stage != nil {
		s.stage.Discard()
	}
	return s.c.marker(input), nil
}

// discardSink keeps nothing of a string read after the window refused.
type discardSink struct{}

func (discardSink) Write(p []byte) (int, error) { return len(p), nil }
func (discardSink) Close() (string, error)      { return "", nil }
