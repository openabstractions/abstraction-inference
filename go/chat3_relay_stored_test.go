package inference

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	storageapi "github.com/openabstractions/abstraction-storage/go/abstraction/storage/content"
	digestfmt "github.com/openabstractions/abstraction-storage/go/digest"
)

// pairedStore is a paired runtime's text store as its content services show
// it to one key.
type pairedStore struct {
	mu       sync.Mutex
	objects  map[string][]byte
	uploads  map[string]*pairedUpload
	begins   int
	appended int
	// dropAfter fails the next Append once this many have been accepted.
	dropAfter int
	// refuseCommit answers every Commit forbidden, as a paired runtime whose
	// rights refuse the key's pictures.
	refuseCommit bool
}

type pairedUpload struct {
	digest string
	size   int64
	data   []byte
}

func newPairedStore() *pairedStore {
	return &pairedStore{objects: map[string][]byte{}, uploads: map[string]*pairedUpload{}, dropAfter: -1}
}

func (s *pairedStore) Open(string) (storageapi.OpenResult, error) {
	return storageapi.OpenResult{Outcome: storageapi.OpenOutcomeUnsupported}, nil
}
func (s *pairedStore) Read(string, int64, int64) (storageapi.ReadResult, error) {
	return storageapi.ReadResult{Outcome: storageapi.ReadOutcomeForbidden}, nil
}
func (s *pairedStore) Close(string) (storageapi.CloseResult, error) {
	return storageapi.CloseResult{Outcome: storageapi.CloseOutcomeGap}, nil
}
func (s *pairedStore) Missing(digests []string) (storageapi.MissingResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	missing := []string{}
	for _, d := range digests {
		if s.objects[d] == nil {
			missing = append(missing, d)
		}
	}
	return storageapi.MissingResult{Outcome: storageapi.MissingOutcomeAnswered, Missing: missing}, nil
}
func (s *pairedStore) Begin(request, digest string, size int64) (storageapi.BeginResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.begins++
	if u := s.uploads[request]; u != nil {
		return storageapi.BeginResult{Outcome: storageapi.BeginOutcomeStarted, Upload: &storageapi.Upload{Handle: request, Digest: digest, Size: size, Received: int64(len(u.data))}, Limit: 1 << 40}, nil
	}
	s.uploads[request] = &pairedUpload{digest: digest, size: size}
	return storageapi.BeginResult{Outcome: storageapi.BeginOutcomeStarted, Upload: &storageapi.Upload{Handle: request, Digest: digest, Size: size}, Limit: 1 << 40}, nil
}
func (s *pairedStore) Append(handle string, offset int64, data []byte) (storageapi.AppendResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dropAfter == 0 {
		s.dropAfter = -1
		return storageapi.AppendResult{}, errors.New("connection lost")
	}
	if s.dropAfter > 0 {
		s.dropAfter--
	}
	u := s.uploads[handle]
	if u == nil || offset != int64(len(u.data)) {
		return storageapi.AppendResult{Outcome: storageapi.AppendOutcomeGap}, nil
	}
	u.data = append(u.data, data...)
	s.appended += len(data)
	return storageapi.AppendResult{Outcome: storageapi.AppendOutcomeAccepted, Received: int64(len(u.data))}, nil
}
func (s *pairedStore) Commit(handle string) (storageapi.CommitResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuseCommit {
		return storageapi.CommitResult{Outcome: storageapi.CommitOutcomeForbidden}, nil
	}
	u := s.uploads[handle]
	sum := sha256.Sum256(u.data)
	if digestfmt.Hex(sum[:]) != u.digest {
		return storageapi.CommitResult{Outcome: storageapi.CommitOutcomeMismatch}, nil
	}
	s.objects[u.digest] = u.data
	delete(s.uploads, handle)
	return storageapi.CommitResult{Outcome: storageapi.CommitOutcomeCommitted, Stored: &storageapi.Stored{Digest: u.digest, Size: u.size, Evidence: storageapi.EvidenceHashed}}, nil
}
func (s *pairedStore) Abort(string) (storageapi.AbortResult, error) {
	return storageapi.AbortResult{Outcome: storageapi.AbortOutcomeGap}, nil
}
func (s *pairedStore) Usage() (storageapi.WriterUsageResult, error) {
	return storageapi.WriterUsageResult{Outcome: storageapi.WriterUsageOutcomeForbidden}, nil
}

// pairedChat records the request a paired runtime's chat@4 Start received.
type pairedChat struct {
	started *wire.RequestV4
	// forget, when set, empties store at the first Start, which then reads
	// content:unknown, as a sweep between Missing and Start would.
	forget *pairedStore
}

func (c *pairedChat) GetHistoryWindow() (wire.ChatHistoryRead, error) {
	return wire.ChatHistoryRead{}, nil
}
func (c *pairedChat) Start(r wire.RequestV3) (wire.ChatAdmission, error) {
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeInvalid, Reason: "v3"}, nil
}
func (c *pairedChat) Observe(string, int64, int64, int64, int64) (wire.ChatPage, error) {
	return wire.ChatPage{}, nil
}
func (c *pairedChat) Cancel(string) (wire.ChatCancellation, error) {
	return wire.ChatCancellation{}, nil
}

type pairedChatV4 struct{ *pairedChat }

func (c pairedChatV4) Start(r wire.RequestV4) (wire.ChatAdmission, error) {
	if c.forget != nil {
		c.forget.mu.Lock()
		c.forget.objects = map[string][]byte{}
		c.forget.mu.Unlock()
		c.forget = nil
		return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeInvalid, Reason: "content:unknown"}, nil
	}
	c.started = &r
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: "op"}, nil
}

type pairedTransport struct {
	store *pairedStore // nil: a paired runtime before 0.9.1
	chat  *pairedChat
}

func (t pairedTransport) ExchangeFrame(frame []byte) ([]byte, error) {
	if service, _ := storageapi.ServiceName(frame); strings.HasPrefix(service, "abstraction.storage/") {
		if t.store == nil {
			return storageapi.ServeEndpoint(frame, "fixture", "")
		}
		return storageapi.ServeEndpoint(frame, "fixture", "", &storageapi.ContentReaderDispatcher{Handler: t.store}, &storageapi.ContentWriterDispatcher{Handler: t.store})
	}
	return wire.ServeEndpoint(frame, "fixture", "", &wire.ChatV3Dispatcher{Handler: t.chat}, &wire.ChatV4Dispatcher{Handler: pairedChatV4{t.chat}})
}

// relayLists stores lists of n messages each of size text bytes in local and
// returns their digests.
func relayLists(t *testing.T, local map[string][]byte, lists, messages, size int) []string {
	t.Helper()
	var digests []string
	for l := range lists {
		var encoded []byte
		encoded = append(encoded, '[')
		for m := range messages {
			if m > 0 {
				encoded = append(encoded, ',')
			}
			text := strings.Repeat(string(rune('a'+(l+m)%26)), size)
			message := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: text}}}
			encoded = append(encoded, wire.EncodeChatMessageAt(&message, 1)...)
		}
		encoded = append(encoded, ']')
		sum := sha256.Sum256(encoded)
		digest := digestfmt.Hex(sum[:])
		local[digest] = encoded
		digests = append(digests, digest)
	}
	return digests
}

func relayRequest(lists []string) wire.RequestV4 {
	r := wire.RequestV4{Identity: acceptance.RequestIdentity{Key: "relay-test-key"}}
	r.Content.MessageLists = lists
	r.Content.Messages = []wire.ChatMessage{{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "newest"}}}}
	return r
}

// A relayed chat that names stored lists reaches a paired runtime byte-equal
// through its store; the next turn writes only its newest list; a lost
// connection resumes the upload; a paired runtime before 0.9.1 takes what
// fits one frame inline and reads the rest as the context overflow.
func TestRelayWritesWhatThePairedRuntimeLacks(t *testing.T) {
	local := map[string][]byte{}
	opener := func(_ context.Context, _ Subject, digest string) (io.ReadCloser, ContentOutcome) {
		b, ok := local[digest]
		if !ok {
			return nil, ContentUnknown
		}
		return io.NopCloser(bytes.NewReader(b)), ContentResolved
	}
	store := newPairedStore()
	chat := &pairedChat{}
	transport := pairedTransport{store: store, chat: chat}
	client := func() relayClient {
		return relayClient{ChatV3Client: wire.NewChatV3Client(transport), v4: wire.NewChatV4Client(transport), versions: &relayVersions{},
			stored: &relayStore{open: opener, subject: Subject{Account: "acct", Program: `C:\Apps\chat.exe`}, transport: transport}, ctx: context.Background()}
	}

	lists := relayLists(t, local, 4, 40, 6000) // four lists of about 240 KiB
	store.dropAfter = 2                        // the third Append loses its connection
	if _, err := client().Start(relayRequest(lists[:3])); err == nil {
		t.Fatal("a lost connection must fail the Start")
	}
	if a, err := client().Start(relayRequest(lists[:3])); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("retry: %+v %v", a, err)
	}
	for _, d := range lists[:3] {
		if !bytes.Equal(store.objects[d], local[d]) {
			t.Fatalf("list %s arrived changed", d)
		}
	}
	firstBytes := len(local[lists[0]]) + len(local[lists[1]]) + len(local[lists[2]])
	if store.appended != firstBytes {
		t.Fatalf("the retry resent bytes: appended %d of %d", store.appended, firstBytes)
	}
	if chat.started == nil || len(chat.started.Content.MessageLists) != 3 {
		t.Fatalf("Start did not carry the digests: %+v", chat.started)
	}

	store.appended, store.begins = 0, 0
	if a, err := client().Start(relayRequest(lists)); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("next turn: %+v %v", a, err)
	}
	if store.begins != 1 || store.appended != len(local[lists[3]]) {
		t.Fatalf("the next turn wrote %d objects, %d bytes; want only its newest list", store.begins, store.appended)
	}

	// A paired runtime before 0.9.1.
	old := pairedTransport{chat: &pairedChat{}}
	oldClient := func() relayClient {
		return relayClient{ChatV3Client: wire.NewChatV3Client(old), v4: wire.NewChatV4Client(old), versions: &relayVersions{},
			stored: &relayStore{open: opener, subject: Subject{Account: "acct", Program: `C:\Apps\chat.exe`}, transport: old}, ctx: context.Background()}
	}
	small := relayLists(t, local, 2, 10, 3000)
	if a, err := oldClient().Start(relayRequest(small)); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("a chat that fits one frame must go inline: %+v %v", a, err)
	}
	if got := old.chat.started; got == nil || len(got.Content.MessageLists) != 0 || len(got.Content.Messages) != 21 {
		t.Fatalf("inline request: %+v", got)
	}
	old.chat.started = nil
	// Five lists of 240 KiB: a little past one frame of 1 MiB.
	large := append(slices.Clone(lists), relayLists(t, local, 1, 40, 6000)...)
	if a, err := oldClient().Start(relayRequest(large)); err != nil || !strings.HasPrefix(a.Reason, overflowReasonPrefix) {
		t.Fatalf("a chat past one frame must read as the overflow: %+v %v", a, err)
	}
	if old.chat.started != nil {
		t.Fatal("an oversized chat reached a paired runtime before 0.9.1")
	}
}

// An embed batch past one frame reaches a paired runtime as runs of one
// frame each, in input order.
func TestEmbedBatchesFitOneFrame(t *testing.T) {
	req := wire.EmbedRequest{Model: "m"}
	for i := range 40 {
		req.Inputs = append(req.Inputs, strings.Repeat(string(rune('a'+i%26)), 64<<10))
	}
	batches := embedBatches(req)
	if len(batches) < 3 {
		t.Fatalf("%d batches for 2.5 MiB", len(batches))
	}
	var joined []string
	for _, b := range batches {
		one := req
		one.Inputs = b
		if embedSize(one) > relayFrame {
			t.Fatalf("a batch of %d inputs passes one frame", len(b))
		}
		joined = append(joined, b...)
	}
	if !slices.Equal(joined, req.Inputs) {
		t.Fatal("batches changed the inputs or their order")
	}
	small := wire.EmbedRequest{Model: "m", Inputs: []string{"one", "two"}}
	if got := embedBatches(small); len(got) != 1 {
		t.Fatalf("a small batch was split: %d", len(got))
	}
}

// A picture in a relayed chat reaches a paired runtime through its store; a
// paired runtime that refuses the key's pictures reads as a refusal; one
// before 0.9.1 reads as a sentence that names it.
func TestRelayCarriesPicturesToThePairedRuntime(t *testing.T) {
	picture := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{0x80, 0x01}, 600<<10)...)
	sum := sha256.Sum256(picture)
	digest := digestfmt.Hex(sum[:])
	pictures := func(_ context.Context, _ Subject, d string) (io.ReadCloser, ContentOutcome) {
		if d != digest {
			return nil, ContentUnknown
		}
		return io.NopCloser(bytes.NewReader(picture)), ContentResolved
	}
	texts := func(context.Context, Subject, string) (io.ReadCloser, ContentOutcome) { return nil, ContentUnknown }
	request := relayRequest(nil)
	request.Content.Messages[0].Parts = append(request.Content.Messages[0].Parts, wire.ChatInputPart{Kind: wire.PartKindImage, Digest: digest, MediaType: "image/png"})
	client := func(transport pairedTransport) relayClient {
		return relayClient{ChatV3Client: wire.NewChatV3Client(transport), v4: wire.NewChatV4Client(transport), versions: &relayVersions{},
			stored: &relayStore{open: texts, pictures: pictures, subject: Subject{Account: "acct", Program: `C:\Apps\chat.exe`}, transport: transport, computer: "Studio"}, ctx: context.Background()}
	}

	paired := pairedTransport{store: newPairedStore(), chat: &pairedChat{}}
	if a, err := client(paired).Start(request); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("picture start: %+v %v", a, err)
	}
	if !bytes.Equal(paired.store.objects[digest], picture) {
		t.Fatal("the picture did not arrive byte-equal")
	}

	refusing := pairedTransport{store: newPairedStore(), chat: &pairedChat{}}
	refusing.store.refuseCommit = true
	a, err := client(refusing).Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeNotPermitted || refusing.chat.started != nil {
		t.Fatalf("a paired runtime's no must read as a no: %+v %v", a, err)
	}

	old := pairedTransport{chat: &pairedChat{}}
	a, err = client(old).Start(request)
	if err != nil || a.Reason != pairedPicturesReason+"Studio" || old.chat.started != nil {
		t.Fatalf("a paired runtime before 0.9.1: %+v %v", a, err)
	}
}

// Stored text the paired runtime let go between Missing and Start is sent
// again, once, and the chat starts.
func TestRelaySendsAgainWhatThePairedRuntimeLetGo(t *testing.T) {
	local := map[string][]byte{}
	opener := func(_ context.Context, _ Subject, digest string) (io.ReadCloser, ContentOutcome) {
		b, ok := local[digest]
		if !ok {
			return nil, ContentUnknown
		}
		return io.NopCloser(bytes.NewReader(b)), ContentResolved
	}
	store := newPairedStore()
	chat := &pairedChat{forget: store}
	transport := pairedTransport{store: store, chat: chat}
	c := relayClient{ChatV3Client: wire.NewChatV3Client(transport), v4: wire.NewChatV4Client(transport), versions: &relayVersions{},
		stored: &relayStore{open: opener, subject: Subject{Account: "acct", Program: `C:\Apps\chat.exe`}, transport: transport}, ctx: context.Background()}
	lists := relayLists(t, local, 2, 20, 6000)
	a, err := c.Start(relayRequest(lists))
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted || chat.started == nil {
		t.Fatalf("a second send must start the chat: %+v %v", a, err)
	}
	for _, d := range lists {
		if !bytes.Equal(store.objects[d], local[d]) {
			t.Fatal("the lists were not sent again")
		}
	}
}
