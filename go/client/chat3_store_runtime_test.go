package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	inferenceclient "github.com/openabstractions/abstraction-inference/go/client"
	storageapi "github.com/openabstractions/abstraction-storage/go/abstraction/storage/content"
	storageclient "github.com/openabstractions/abstraction-storage/go/client"
)

// serveFrames answers each framed call on a native endpoint with Program
// proof through serve, until the test ends.
func serveFrames(t *testing.T, name string, serve func([]byte) ([]byte, error)) string {
	t.Helper()
	if runtime.GOOS == "darwin" {
		t.Skip("macOS proves a caller's program over XPC only; go/service runs these answers there")
	}
	endpoint := `\\.\pipe\oa-chat-store-` + name + "-" + strconv.Itoa(os.Getpid()) + "-" + strconv.FormatInt(chatStoreSeq.Add(1), 36)
	if runtime.GOOS != "windows" {
		// A caller refuses an endpoint in a folder others can enter.
		folder := t.TempDir()
		if err := os.Chmod(folder, 0o700); err != nil {
			t.Fatal(err)
		}
		endpoint = folder + "/" + name + ".sock"
	}
	l, err := listen.ListenFramed(endpoint, listen.Program)
	if err != nil {
		t.Fatal(err)
	}
	sessions := listen.Sessions(l, listen.SessionOptions{MaxSessions: 16})
	ctx, cancel := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	workers.Go(func() {
		for {
			conn, err := sessions.Accept()
			if err != nil {
				return
			}
			workers.Go(func() {
				defer conn.Close()
				call, err := listen.ReceiveFramed(ctx, conn, listen.Program, 1<<20)
				if err != nil {
					return
				}
				defer call.Close()
				if reply, err := serve(call.Frame); err == nil {
					_ = call.Reply(reply)
				}
			})
		}
	})
	t.Cleanup(func() { cancel(); _ = sessions.Close(); workers.Wait() })
	return endpoint
}

// chatStarts records chat@3 and chat@4 Starts.
type chatStarts struct {
	mu sync.Mutex
	v3 []wire.RequestV3
	v4 []wire.RequestV4
}

type v3Starts struct {
	wire.ChatV3
	*chatStarts
}

func (s v3Starts) Start(r wire.RequestV3) (wire.ChatAdmission, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.v3 = append(s.v3, r)
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted}, nil
}

type v4Starts struct {
	wire.ChatV4
	*chatStarts
}

func (s v4Starts) Start(r wire.RequestV4) (wire.ChatAdmission, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.v4 = append(s.v4, r)
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted}, nil
}

// refusingStore answers Missing forbidden while refuse is set, else reports
// nothing missing.
type refusingStore struct {
	storageapi.ContentReader
	refuse atomic.Bool
}

func (s *refusingStore) Missing([]string) (storageapi.MissingResult, error) {
	if s.refuse.Load() {
		return storageapi.MissingResult{Outcome: storageapi.MissingOutcomeForbidden, Missing: []string{}}, nil
	}
	return storageapi.MissingResult{Outcome: storageapi.MissingOutcomeAnswered, Missing: []string{}}, nil
}

func longChat() wire.RequestV4 {
	messages := make([]wire.ChatMessage, 0, 1200)
	for i := range 1200 {
		messages = append(messages, wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: fmt.Sprintf("%d ", i) + strings.Repeat("x", 2048)}}})
	}
	return wire.RequestV4{Target: wire.ChatTarget{Model: "stand-in"}, Content: wire.ChatContentV4{Messages: messages}}
}

// A store that refused this program's chat text and stores it later, as an
// updated runtime or a permission granted since does, gets the next long
// chat as stored lists on the same ChatV3.
func TestChatStoreTriesStoredTextAgainOnceTheStoreAnswers(t *testing.T) {
	starts := &chatStarts{}
	chat := serveFrames(t, "chat", func(frame []byte) ([]byte, error) {
		return wire.ServeEndpoint(frame, "openabstractions", "", &wire.ChatV3Dispatcher{Handler: v3Starts{chatStarts: starts}}, &wire.ChatV4Dispatcher{Handler: v4Starts{chatStarts: starts}})
	})
	reader := &refusingStore{}
	reader.refuse.Store(true)
	content := serveFrames(t, "content", func(frame []byte) ([]byte, error) {
		return storageapi.ServeEndpoint(frame, "openabstractions", "", &storageapi.ContentReaderDispatcher{Handler: reader})
	})
	store := listen.FrameClient{Endpoint: content}
	client := inferenceclient.NewChatV3WithTransport(listen.FrameClient{Endpoint: chat}).WithStore(inferenceclient.ChatV3Store{
		Reader: storageclient.NewWithTransport(store), Writer: storageclient.NewWriterWithTransport(store)})
	request := longChat()
	if _, err := client.StartV4(t.Context(), request); !errors.Is(err, inferenceclient.ErrRequestCannotTravel) || !strings.Contains(err.Error(), "content:forbidden") {
		t.Fatalf("a refused long chat answered %v, want the content:forbidden overflow", err)
	}
	reader.refuse.Store(false)
	if a, err := client.StartV4(t.Context(), request); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("the long chat once the store answers: %+v %v", a, err)
	}
	if len(starts.v4) != 1 || len(starts.v4[0].Content.MessageLists) == 0 {
		t.Fatalf("the runtime received %d chat@4 starts, want one with stored lists", len(starts.v4))
	}
}

// A runtime before 0.9.1 serves chat@3 without content-reader@1: a long
// chat meets the unknown service at Missing and reads as "the runtime takes
// chat@3 only".
func TestChatStoreReadsAnOlderRuntimeAtTheUpload(t *testing.T) {
	starts := &chatStarts{}
	older := serveFrames(t, "older", func(frame []byte) ([]byte, error) {
		return wire.ServeEndpoint(frame, "openabstractions", "0.9.0", &wire.ChatV3Dispatcher{Handler: v3Starts{chatStarts: starts}})
	})
	transport := listen.FrameClient{Endpoint: older}
	client := inferenceclient.NewChatV3WithTransport(transport).WithStore(inferenceclient.ChatV3Store{
		Reader: storageclient.NewWithTransport(transport), Writer: storageclient.NewWriterWithTransport(transport)})
	_, err := client.StartV4(t.Context(), longChat())
	if !errors.Is(err, inferenceclient.ErrRequestCannotTravel) || !strings.Contains(err.Error(), "the runtime takes chat@3 only") {
		t.Fatalf("a long chat to a 0.9.0 runtime answered %v", err)
	}
	short := wire.RequestV4{Content: wire.ChatContentV4{Messages: []wire.ChatMessage{{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "hi"}}}}}}
	if a, err := client.StartV4(t.Context(), short); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted || len(starts.v3) != 1 {
		t.Fatalf("a short chat to a 0.9.0 runtime: %+v %v, %d chat@3 starts", a, err, len(starts.v3))
	}
}

// rowStore is a content store that fails one call as a row of
// testdata/store-failures.json says and answers every other call well.
type rowStore struct {
	storageapi.ContentReader
	call, how, answer string
	// entered is closed when the failing call arrives; release lets it end.
	entered, release chan struct{}
	once             sync.Once
	// dropped is set when the failing call drops its connection.
	dropped atomic.Bool
}

// failing answers whether call is the row's, and an error to drop the
// connection with when the row drops it.
func (s *rowStore) failing(call string) (bool, error) {
	if s.call != call {
		return false, nil
	}
	switch s.how {
	case "status":
		s.dropped.Store(true)
		return true, errors.New("the store dropped the connection")
	case "thrown":
		if s.answer == "timeout" {
			s.once.Do(func() { close(s.entered) })
			<-s.release
			return true, errors.New("the caller gave up")
		}
	}
	return true, nil
}

func (s *rowStore) Missing(digests []string) (storageapi.MissingResult, error) {
	if fail, err := s.failing("missing"); err != nil {
		return storageapi.MissingResult{}, err
	} else if fail {
		outcome, _ := storageapi.ParseMissingOutcome(s.answer)
		return storageapi.MissingResult{Outcome: outcome, Missing: []string{}}, nil
	}
	return storageapi.MissingResult{Outcome: storageapi.MissingOutcomeAnswered, Missing: digests}, nil
}

func (s *rowStore) Begin(request, digest string, size int64) (storageapi.BeginResult, error) {
	if fail, err := s.failing("begin"); err != nil {
		return storageapi.BeginResult{}, err
	} else if fail {
		outcome, _ := storageapi.ParseBeginOutcome(s.answer)
		return storageapi.BeginResult{Outcome: outcome}, nil
	}
	return storageapi.BeginResult{Outcome: storageapi.BeginOutcomeStarted, Upload: &storageapi.Upload{Handle: "h-" + digest, Digest: digest, Size: size}}, nil
}

func (s *rowStore) Append(handle string, offset int64, data []byte) (storageapi.AppendResult, error) {
	if fail, err := s.failing("append"); err != nil {
		return storageapi.AppendResult{}, err
	} else if fail {
		outcome, _ := storageapi.ParseAppendOutcome(s.answer)
		if s.how == "stalled" {
			return storageapi.AppendResult{Outcome: outcome, Received: offset}, nil
		}
		return storageapi.AppendResult{Outcome: outcome}, nil
	}
	return storageapi.AppendResult{Outcome: storageapi.AppendOutcomeAccepted, Received: offset + int64(len(data))}, nil
}

func (s *rowStore) Commit(handle string) (storageapi.CommitResult, error) {
	if fail, err := s.failing("commit"); err != nil {
		return storageapi.CommitResult{}, err
	} else if fail {
		outcome, _ := storageapi.ParseCommitOutcome(s.answer)
		return storageapi.CommitResult{Outcome: outcome}, nil
	}
	return storageapi.CommitResult{Outcome: storageapi.CommitOutcomeCommitted, Stored: &storageapi.Stored{Digest: strings.TrimPrefix(handle, "h-")}}, nil
}

func (s *rowStore) Abort(string) (storageapi.AbortResult, error) {
	return storageapi.AbortResult{Outcome: storageapi.AbortOutcomeAborted}, nil
}

func (s *rowStore) Usage() (storageapi.WriterUsageResult, error) {
	return storageapi.WriterUsageResult{Outcome: storageapi.WriterUsageOutcomeUnavailable}, nil
}

// Each content-store failure reads as the kind the JavaScript library reads
// it as (testdata/store-failures.json): unavailable is tried again, refused
// ends the request with the store's word, and only cannot_travel reads as a
// request too long.
func TestEachStoreFailureReadsAsWhatTheCallerSees(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "testdata", "store-failures.json"))
	if err != nil {
		t.Fatal(err)
	}
	var table struct {
		Rows []struct{ Call, How, Answer, Kind string }
	}
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatal(err)
	}
	parses := map[string]func(string) bool{
		"missing": func(w string) bool { _, ok := storageapi.ParseMissingOutcome(w); return ok },
		"begin":   func(w string) bool { _, ok := storageapi.ParseBeginOutcome(w); return ok },
		"append":  func(w string) bool { _, ok := storageapi.ParseAppendOutcome(w); return ok },
		"commit":  func(w string) bool { _, ok := storageapi.ParseCommitOutcome(w); return ok },
	}
	ran := 0
	for _, row := range table.Rows {
		name := fmt.Sprintf("%s %s %s", row.Call, row.How, row.Answer)
		switch {
		case row.How == "answer" && !parses[row.Call](row.Answer):
			t.Logf("left out: %s: the Go store contract has no such outcome for this call", name)
			continue
		case row.How == "answer" && row.Call == "append" && row.Answer == "out_of_order":
			t.Logf("left out: %s: the Go writer resumes at the offset the store received", name)
			continue
		case row.How == "status" && row.Answer == "8":
			t.Logf("left out: %s: the transport refuses a store that fails its proof before any call; listen's tests hold that refusal", name)
			continue
		}
		ran++
		store := &rowStore{call: row.Call, how: row.How, answer: row.Answer, entered: make(chan struct{}), release: make(chan struct{})}
		older := row.How == "thrown" && row.Answer == "unknown_method"
		calls := 0
		content := serveFrames(t, "content", func(frame []byte) ([]byte, error) {
			calls++
			if older && (row.Call == "missing" || calls > map[string]int{"begin": 1, "append": 2, "commit": 3}[row.Call]) {
				// A runtime without content-reader@1 or its writer.
				return storageapi.ServeEndpoint(frame, "openabstractions", "0.9.0")
			}
			reply, err := storageapi.ServeEndpoint(frame, "openabstractions", "", &storageapi.ContentReaderDispatcher{Handler: store}, &storageapi.ContentWriterDispatcher{Handler: store})
			if store.dropped.Load() {
				// The connection closes with no reply.
				return nil, errors.New("dropped")
			}
			return reply, err
		})
		chat := serveFrames(t, "chat", func(frame []byte) ([]byte, error) {
			return wire.ServeEndpoint(frame, "openabstractions", "", &wire.ChatV4Dispatcher{Handler: v4Starts{chatStarts: &chatStarts{}}})
		})
		transport := listen.FrameClient{Endpoint: content}
		client := inferenceclient.NewChatV3WithTransport(listen.FrameClient{Endpoint: chat}).WithStore(inferenceclient.ChatV3Store{
			Reader: storageclient.NewWithTransport(transport), Writer: storageclient.NewWriterWithTransport(transport)})
		ctx, cancel := context.WithCancel(t.Context())
		if row.How == "thrown" && row.Answer == "timeout" {
			go func() {
				select {
				case <-store.entered:
					cancel()
				case <-ctx.Done():
				}
			}()
		}
		_, err := client.StartV4(ctx, longChat())
		cancel()
		close(store.release)
		var got string
		switch {
		case errors.Is(err, inferenceclient.ErrStoreUnavailable):
			got = "unavailable"
		case errors.Is(err, inferenceclient.ErrStoreRefused):
			got = "refused"
		case errors.Is(err, inferenceclient.ErrStorageFull):
			got = "full"
		case errors.Is(err, inferenceclient.ErrRequestCannotTravel) && strings.Contains(err.Error(), "content:forbidden"):
			got = "forbidden"
		case errors.Is(err, inferenceclient.ErrRequestCannotTravel):
			got = "cannot_travel"
		}
		if got != row.Kind {
			t.Errorf("%s reads as %q, want %q: %v", name, got, row.Kind, err)
		}
	}
	if ran < len(table.Rows)/2 {
		t.Fatalf("%d of %d rows ran", ran, len(table.Rows))
	}
	t.Logf("%d of %d rows ran, %d left out", ran, len(table.Rows), len(table.Rows)-ran)
}

// chatStoreSeq numbers the fixture endpoints of one test process.
var chatStoreSeq atomic.Int64
