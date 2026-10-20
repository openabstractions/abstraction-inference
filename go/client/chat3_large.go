package client

// A chat@3 request of any size. A request whose encoding
// fits one IPC frame travels inline, as one Start. A larger one keeps its
// newest messages, tools and options inline and names its older messages by
// stored message lists: runs of whole messages cut from the oldest, each
// closing when the next message would take its encoding past one frame, so
// earlier turns keep their digests. A part whose message exceeds a frame is
// stored on its own and named by ChatInputPart.Digest. Storage gets only
// what Missing reports the store lacks, through content-writer@1 in 64 KiB
// appends. The library holds one stored piece's encoding at a time.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	identity "github.com/openabstractions/abstraction-identity/go/abstraction/identity/api"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatlists"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	storageapi "github.com/openabstractions/abstraction-storage/go/abstraction/storage/content"
	storageclient "github.com/openabstractions/abstraction-storage/go/client"
)

// chatFrame is identity's ipc_default_max_frame: the largest frame every OA
// IPC endpoint takes.
const chatFrame = int(identity.IPCDefaultMaxFrame)

const (
	missingBatch = 256
	// uploadsAtOnce is the uploads in flight per request, as the
	// JavaScript library measured.
	uploadsAtOnce = 4
)

// ChatV3Store is where a request larger than one frame keeps its older
// messages: the runtime's content-reader@1 for Missing and its
// content-writer@1 for the uploads.
type ChatV3Store struct {
	Reader *storageclient.Client
	Writer *storageclient.Writer
	// inline is set once the store refused this program's chat text. While
	// set, a Start past one frame first asks Missing for one digest: an
	// answer means the runtime now stores this program's text (updated, or
	// granted since).
	inline *atomic.Bool
}

// WithStore answers a ChatV3 whose Start sends a request of any size
// through store.
func (c *ChatV3) WithStore(store ChatV3Store) *ChatV3 {
	store.inline = new(atomic.Bool)
	return &ChatV3{transport: c.transport, store: &store}
}

// ErrRequestCannotTravel is a request that cannot travel: the runtime or
// store lacks stored text, the upload was refused, or the inline remainder
// still exceeds one frame. A caller reports it as the host's context
// overflow.
var ErrRequestCannotTravel = chatlists.ErrCannotTravel

// ErrStorageFull is the store refusing an upload for room; the same request
// travels once there is room.
var ErrStorageFull = errors.New("OpenAbstractions: the content store has no room")

// ErrStoreForbidden is the store refusing this program's chat text (Missing or
// Begin forbidden). A ChatV3 with a store then sends its chats inline;
// PrepareChatV4 answers it to its caller.
var ErrStoreForbidden = errors.New("OpenAbstractions: this program's chats stay inline")

var cannotTravel = chatlists.CannotTravel

// ErrStoreUnavailable is the store not answering this time: busy,
// unavailable, gap, out_of_order, incomplete, or a dropped
// connection. Nothing about the request is wrong: the same request travels
// once the store answers, and a caller tries it again as its own deadline
// allows, as a busy runtime.
var ErrStoreUnavailable = errors.New("OpenAbstractions: the content store did not answer")

// ErrStoreRefused is the store refusing this request for a reason trying
// again does not change: a stored text unknown again after a full upload, an
// upload that mismatched twice, a runtime that did not prove itself, or
// another error. It is not retried and never reads as a request too long.
var ErrStoreRefused = errors.New("OpenAbstractions: the content store refused this chat")

// The kinds of store failure are shared with the JavaScript library
// (testdata/store-failures.json).
var (
	lastingWords = map[string]bool{"unsupported": true, "too_large": true, "invalid": true}
	passingWords = map[string]bool{"busy": true, "unavailable": true, "gap": true, "out_of_order": true, "incomplete": true}
)

func storeUnavailable(word string, cause error) error {
	if cause != nil {
		return fmt.Errorf("%w (%s): %w", ErrStoreUnavailable, word, cause)
	}
	return fmt.Errorf("%w (%s)", ErrStoreUnavailable, word)
}

func storeRefusal(word string, cause error) error {
	if cause != nil {
		return fmt.Errorf("%w (%s): %w", ErrStoreRefused, word, cause)
	}
	return fmt.Errorf("%w (%s)", ErrStoreRefused, word)
}

// storeRefused is what a store call's outcome word other than success means.
func storeRefused(call, word string, cause error) error {
	switch {
	case lastingWords[word]:
		return cannotTravel(call+" "+word, cause)
	case passingWords[word]:
		return storeUnavailable(call+" "+word, cause)
	}
	return storeRefusal(call+" "+word, cause)
}

// storeThrew is what a store call that failed without an outcome means: an
// older runtime takes no lists, a dropped connection passes, and anything
// else, a runtime that failed its proof or the caller's deadline among them,
// is a refusal of its own.
func storeThrew(call string, err error) error {
	switch {
	case olderRuntime(err):
		return cannotTravel("the runtime takes chat@3 only", err)
	case errors.Is(err, listen.ErrServerUntrusted):
		return storeRefusal(call+" untrusted", err)
	case droppedConnection(err):
		return storeUnavailable(call+" disconnected", err)
	}
	return storeRefusal(call+" failed", err)
}

// droppedConnection reports a store connection that closed, reset or could
// not be opened, as the native connector's Disconnected, IoError and
// OpenIoError do.
func droppedConnection(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	for _, dropped := range []error{io.EOF, io.ErrUnexpectedEOF, net.ErrClosed, os.ErrNotExist, syscall.ECONNRESET, syscall.ECONNABORTED, syscall.ECONNREFUSED, syscall.EPIPE} {
		if errors.Is(err, dropped) {
			return true
		}
	}
	var op *net.OpError
	var path *fs.PathError
	return errors.As(err, &op) && !op.Timeout() || errors.As(err, &path)
}

// contentUnknown reports a Start refused because a stored list or part is
// unknown to the store.
func contentUnknown(a wire.ChatAdmission) bool {
	return a.Outcome == wire.ChatStartOutcomeInvalid && strings.SplitN(a.Reason, ": ", 2)[0] == "content:unknown"
}

// startStored is Start with a store: inline when it fits, else lists,
// uploads and Start, uploading everything once more after content:unknown.
func (c *ChatV3) startStored(ctx context.Context, r wire.RequestV4) (wire.ChatAdmission, error) {
	asked := false
	for everything := false; ; everything = true {
		if c.store.inline.Load() {
			size, err := chatlists.RequestSize(&r)
			if err != nil {
				return wire.ChatAdmission{}, err
			}
			if size <= chatFrame {
				return c.startV4(ctx, r)
			}
			if asked || !c.storesAgain(ctx) {
				return wire.ChatAdmission{}, cannotTravel(fmt.Sprintf("content:forbidden: this program may not store chat text, and the request is %d bytes inline, past one frame of %d", size, chatFrame), nil)
			}
			asked = true
			c.store.inline.Store(false)
		}
		sent, err := prepareChatV4(ctx, r, *c.store, chatFrame, everything)
		if errors.Is(err, ErrStoreForbidden) {
			if c.store.inline.CompareAndSwap(false, true) {
				log.Printf("OpenAbstractions: the content store refused this program's chat text (forbidden); its chats go inline while it refuses")
			}
			asked = true
			continue
		}
		if err != nil {
			return wire.ChatAdmission{}, err
		}
		a, err := c.startV4(ctx, sent)
		if err != nil || len(sent.Content.MessageLists) == 0 || !contentUnknown(a) {
			return a, err
		}
		if everything {
			// The store lost what it had just taken.
			return wire.ChatAdmission{}, storeRefusal("content:unknown after a full upload", nil)
		}
	}
}

// startV4 starts r on chat@4 and, on a runtime before 0.9.1 that lacks it,
// on chat@3: inline only, its level the nearest chat@3 word.
func (c *ChatV3) startV4(ctx context.Context, r wire.RequestV4) (wire.ChatAdmission, error) {
	t := c.transport.WithContext(ctx)
	a, err := wire.NewChatV4Client(t).Start(r)
	if !chatversion.UnknownVersion(err) {
		return a, err
	}
	older, _, ok := chatversion.Down(r)
	if !ok {
		return wire.ChatAdmission{}, cannotTravel("the runtime takes chat@3 only", nil)
	}
	return wire.NewChatV3Client(t).Start(older)
}

// PrepareChatV4 is r as it travels through store: r itself when it fits one
// frame, else its older messages as stored lists, uploaded where Missing
// reports them lacking. Start on a ChatV3 WithStore runs it.
func PrepareChatV4(ctx context.Context, r wire.RequestV4, store ChatV3Store) (wire.RequestV4, error) {
	return prepareChatV4(ctx, r, store, chatFrame, false)
}

// prepareChatV4 is the request as it travels. Inline when it fits a frame;
// otherwise older messages go to stored lists, and the lists and parts the
// store lacks are uploaded first. everything uploads every piece without
// asking Missing, for the one retry after content:unknown.
func prepareChatV4(ctx context.Context, r wire.RequestV4, store ChatV3Store, frame int, everything bool) (wire.RequestV4, error) {
	if chatlists.TextBytes(&r) <= frame {
		if n, err := chatlists.RequestSize(&r); err == nil && n <= frame {
			return r, nil
		}
	}
	if store.Reader == nil || store.Writer == nil {
		return r, cannotTravel("no content store", nil)
	}
	if len(r.Content.Messages) == 0 {
		return r, cannotTravel("no messages", nil)
	}
	pieces := map[string]chatlists.Piece{}
	cut := chatlists.NewCutter(frame, func(p chatlists.Piece) error {
		pieces[p.Digest] = p
		return nil
	})
	for _, m := range r.Content.Messages {
		if err := cut.Add(m); err != nil {
			return r, err
		}
	}
	sent, err := cut.Finish(nil, r)
	if err != nil {
		return r, err
	}
	return sent, upload(ctx, store, pieces, everything)
}

// storesAgain reports a store that answers Missing for this program again.
func (c *ChatV3) storesAgain(ctx context.Context) bool {
	answer, err := c.store.Reader.Missing(ctx, []string{emptyDigest})
	return err == nil && answer.Outcome == storageapi.MissingOutcomeAnswered
}

// emptyDigest names the empty object, which Missing may be asked about.
const emptyDigest = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// olderRuntime reports a store without the call: a runtime before 0.9.1.
func olderRuntime(err error) bool {
	var s *storageapi.ServiceError
	if !errors.As(err, &s) || s == nil {
		return false
	}
	switch s.Code {
	case storageapi.ServiceErrorCodeUnknownMethod, storageapi.ServiceErrorCodeUnknownService, storageapi.ServiceErrorCodeUnknownVersion:
		return true
	}
	return false
}

// upload stores each piece the store lacks, at most uploadsAtOnce at once.
func upload(ctx context.Context, store ChatV3Store, pieces map[string]chatlists.Piece, everything bool) error {
	digests := make([]string, 0, len(pieces))
	for d := range pieces {
		digests = append(digests, d)
	}
	sort.Strings(digests)
	lacking := map[string]bool{}
	for i := 0; i < len(digests); i += missingBatch {
		batch := digests[i:min(len(digests), i+missingBatch)]
		if everything {
			for _, d := range batch {
				lacking[d] = true
			}
			continue
		}
		answer, err := store.Reader.Missing(ctx, batch)
		if err != nil {
			return storeThrew("Missing", err)
		}
		if answer.Outcome == storageapi.MissingOutcomeForbidden {
			return ErrStoreForbidden
		}
		if answer.Outcome != storageapi.MissingOutcomeAnswered {
			return storeRefused("Missing", answer.Outcome.String(), nil)
		}
		for _, d := range answer.Missing {
			lacking[d] = true
		}
	}
	queue := make(chan chatlists.Piece)
	var wg sync.WaitGroup
	var once sync.Once
	var failed error
	for range uploadsAtOnce {
		wg.Go(func() {
			for p := range queue {
				if err := uploadOne(ctx, store.Writer, p); err != nil {
					once.Do(func() { failed = err })
				}
			}
		})
	}
	for _, d := range digests {
		if lacking[d] {
			queue <- pieces[d]
		}
	}
	close(queue)
	wg.Wait()
	return failed
}

// uploadOne stores one piece. A commit that mismatched stores it once more;
// a second mismatch is the store's refusal.
func uploadOne(ctx context.Context, w *storageclient.Writer, p chatlists.Piece) error {
	err := uploadOnce(ctx, w, p)
	var outcome *storageclient.OutcomeError
	if errors.As(err, &outcome) && outcome.Outcome == "mismatch" {
		err = uploadOnce(ctx, w, p)
	}
	if err == nil || errors.Is(err, ErrStorageFull) || errors.Is(err, ErrStoreForbidden) {
		return err
	}
	if errors.As(err, &outcome) {
		return storeRefused(outcome.Operation, outcome.Outcome, err)
	}
	return storeThrew("upload", err)
}

func uploadOnce(ctx context.Context, w *storageclient.Writer, p chatlists.Piece) error {
	content, err := p.Open()
	if err != nil {
		return err
	}
	request, err := storageclient.NewRequestID()
	if err != nil {
		return cannotTravel("the upload failed", err)
	}
	if _, err := w.Write(ctx, request, p.Digest, content, int64(p.Size)); err != nil {
		var outcome *storageclient.OutcomeError
		if errors.As(err, &outcome) && outcome.Operation == "begin" && outcome.Outcome == "exhausted" {
			return fmt.Errorf("%w: %w", ErrStorageFull, err)
		}
		if errors.As(err, &outcome) && outcome.Operation == "begin" && outcome.Outcome == "forbidden" {
			return ErrStoreForbidden
		}
		return err
	}
	return nil
}
