package inference

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	storage "github.com/openabstractions/abstraction-storage/go"
	storageService "github.com/openabstractions/abstraction-storage/go/service"
)

// A stored recording larger than its caller's whole share of the request
// table reaches an OpenAI-compatible host whole, read from the store as it
// is sent: the host receives every byte under the recording's digest, the
// request states the stored size as its length, and the process does not
// grow by the recording. Before, transcription read the recording whole into
// memory and refused one past the share content:too-large.
func TestARecordingPastTheShareStreamsToTheHost(t *testing.T) {
	store, err := storage.NewContentStore("recordings", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f, _ := transcriptionFixture(t, func(c *Config) {
		// The runtime's opener: the store's authorized stream.
		c.OpenContent = func(ctx context.Context, _ Subject, digest string) (io.ReadCloser, ContentOutcome) {
			stream, status := storageService.OpenAuthorized(ctx, store, func(context.Context, string) error { return nil }, digest)
			if status != "read" {
				return nil, ContentUnknown
			}
			return stream, ContentResolved
		}
	})
	share := f.provider.requests.CallerShareBytes()
	size := share + 2<<20
	digest := storedRecording(t, store, size, true)

	runtime.GC()
	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)
	var mu sync.Mutex
	var peak uint64
	var sampled int64
	f.up.fileDigest = true
	f.up.seen = func(received int64) {
		// Every 8 MiB the host has received, the heap still in use after a
		// collection: freed buffers don't count.
		if received-sampled < 8<<20 {
			return
		}
		sampled = received
		runtime.GC()
		var now runtime.MemStats
		runtime.ReadMemStats(&now)
		mu.Lock()
		peak = max(peak, now.HeapInuse)
		mu.Unlock()
	}

	req := transcriptionRequest(nil)
	req.AudioDigest = digest
	ctx := WithPeer(WithRoute(t.Context(), RouteWindow, "fixture"), &identity.Peer{})
	a := f.provider.StartTranscription(ctx, caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("a recording past the share: %+v", a)
	}
	if _, end := drainTranscription(t, f.provider, caller, a.Operation, 0); end.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("end %+v", end)
	}
	f.provider.runs.Wait()
	posts := f.up.posts()
	if len(posts) != 1 {
		t.Fatalf("the host received %d posts, want 1", len(posts))
	}
	if want := "file=" + digest + " "; !strings.Contains(posts[0].body, want) || strings.Contains(posts[0].body, "broken") {
		t.Fatalf("the host received %q, want the recording whole under %s", posts[0].body, digest)
	}
	if posts[0].length <= size {
		t.Fatalf("the request stated length %d; it carries the stored %d bytes and the form", posts[0].length, size)
	}
	mu.Lock()
	defer mu.Unlock()
	if peak == 0 {
		t.Fatal("the host sampled no memory while the recording arrived")
	}
	if grew := int64(peak) - int64(baseline.HeapInuse); grew > 32<<20 {
		t.Fatalf("the heap grew %d bytes while a %d-byte recording was sent; it must stream", grew, size)
	}
}

// An upload whose stored bytes do not match the digest the request named
// ends before the host has the whole recording: the host never gets a
// complete body to answer, and the call ends invalid content:digest with no
// transcript. The bytes are checked as they pass, never held whole.
func TestARecordingThatDoesNotMatchItsDigestIsNeverAnswered(t *testing.T) {
	named := append([]byte("RIFF\x24\x00\x00\x00WAVEfmt "), make([]byte, 1<<20)...)
	served := bytes.Clone(named)
	served[len(served)-1] = 1
	f, _ := transcriptionFixture(t, func(c *Config) {
		// A store whose object changed under its name, of no stated size.
		c.OpenContent = func(context.Context, Subject, string) (io.ReadCloser, ContentOutcome) {
			return io.NopCloser(bytes.NewReader(served)), ContentResolved
		}
	})
	f.up.fileDigest = true
	var warned lockedLog
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&warned, nil)))
	defer slog.SetDefault(old)
	req := transcriptionRequest(named)
	ctx := WithPeer(WithRoute(t.Context(), RouteWindow, "fixture"), &identity.Peer{})
	a := f.provider.StartTranscription(ctx, caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	deltas, end := drainTranscription(t, f.provider, caller, a.Operation, 0)
	if end.Outcome != wire.ReplyOutcomeInvalid || end.Reason != "content:digest" {
		t.Fatalf("end %+v, want invalid content:digest", end)
	}
	for _, d := range deltas {
		if d.Segment != nil {
			t.Fatalf("a transcript of the changed recording reached the caller: %+v", d.Segment)
		}
	}
	f.provider.runs.Wait()
	for _, post := range f.up.posts() {
		if strings.Contains(post.body, "file=") && !strings.Contains(post.body, "broken") {
			t.Fatalf("the host received a whole body: %q", post.body)
		}
	}
	var line string
	for _, l := range strings.Split(warned.String(), "\n") {
		if strings.Contains(l, "level=WARN") && strings.Contains(l, "did not match its digest") {
			if line != "" {
				t.Fatalf("more than one warning: %q", warned.String())
			}
			line = l
		}
	}
	var sent int64
	for _, field := range strings.Fields(line) {
		fmt.Sscanf(field, "sent=%d", &sent)
	}
	if !strings.Contains(line, "digest="+req.AudioDigest) || !strings.Contains(line, "server=openrouter") ||
		sent <= 0 || sent >= int64(len(named)) {
		t.Fatalf("the warning names %d bytes sent of %d: %q", sent, len(named), line)
	}
}

// lockedLog is a log destination that other goroutines may write while a
// test reads it.
type lockedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}
