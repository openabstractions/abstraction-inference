package inference

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	storage "github.com/openabstractions/abstraction-storage/go"
	storageService "github.com/openabstractions/abstraction-storage/go/service"
)

// storedRecording stores a WAV recording of size bytes in store without
// holding it in memory, and returns its digest. A sparse recording is its
// header and a file extended to size, whose bytes nobody writes.
func storedRecording(t *testing.T, store *storage.ContentStore, size int64, sparse bool) string {
	t.Helper()
	header := []byte("RIFF\x24\x00\x00\x00WAVEfmt ")
	piece := make([]byte, 64<<10)
	write := func(to io.Writer) {
		if _, err := to.Write(header); err != nil {
			t.Fatal(err)
		}
		for left := size - int64(len(header)); left > 0; left -= int64(len(piece)) {
			if _, err := to.Write(piece[:min(left, int64(len(piece)))]); err != nil {
				t.Fatal(err)
			}
		}
	}
	sum := sha256.New()
	write(sum)
	digest := "sha256:" + hex.EncodeToString(sum.Sum(nil))
	ref, err := store.Place(digest, size)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(store.Path(ref))
	if err != nil {
		t.Fatal(err)
	}
	if sparse {
		if _, err := file.Write(header); err != nil {
			t.Fatal(err)
		}
		err = file.Truncate(size)
	} else {
		write(file)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ref); err != nil {
		t.Fatal(err)
	}
	return digest
}

// A stored recording is charged to its caller's share by its stored size
// before a byte of it is read. One larger than the whole share is refused
// content:too-large, and one larger than what is left of it now is busy:
// either way nothing is read, the process does not grow by it and the host
// gets nothing. Before the charge, transcription read a recording whole and
// counted nothing. A recording that fits is charged while its call runs and
// given back when the call ends.
func TestARecordingPastTheShareIsRefusedUnread(t *testing.T) {
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(256 << 20))
	store, err := storage.NewContentStore("recordings", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f, _ := transcriptionFixture(t, func(c *Config) {
		// The runtime's resolver: the store's authorized read, charged.
		c.ResolveContent = func(ctx context.Context, _ Subject, digest string, limit int64) ([]byte, ContentOutcome) {
			data, status := storageService.ReadAuthorizedCharged(ctx, store, func(context.Context, string) error { return nil }, digest, limit, ChargeOf(ctx))
			switch status {
			case "read":
				return data, ContentResolved
			case "too_large":
				return nil, ContentTooLarge
			case "not_found":
				return nil, ContentUnknown
			}
			return nil, ContentUnavailable
		}
	})
	share := f.provider.requests.CallerShareBytes()
	peer := &identity.Peer{}
	ctx := WithPeer(WithRoute(t.Context(), RouteWindow, "fixture"), peer)
	refusedUnread := func(digest string, outcome wire.StartOutcome, reason string) {
		t.Helper()
		req := transcriptionRequest(nil)
		req.AudioDigest = digest
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		a := f.provider.StartTranscription(ctx, caller, req)
		runtime.ReadMemStats(&after)
		if a.Outcome != outcome || a.Reason != reason {
			t.Fatalf("admission %+v, want %v %s", a, outcome, reason)
		}
		if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
			t.Fatalf("the refused recording allocated %d bytes; it must be refused unread", grew)
		}
		if len(f.up.posts()) != 0 {
			t.Fatalf("a refused recording reached the host: %d posts", len(f.up.posts()))
		}
	}

	// Past the whole share: the store reports the size of a sparse file.
	refusedUnread(storedRecording(t, store, share+2<<20, true), wire.StartOutcomeInvalid, "content:too-large")

	// Past what is left: the caller's other requests hold all but 2 MiB.
	held, err := f.provider.requests.Take(listen.CallerOf(peer), share-2<<20)
	if err != nil {
		t.Fatal(err)
	}
	fits := storedRecording(t, store, 3<<20, false)
	refusedUnread(fits, wire.StartOutcomeUnavailable, requestBusyReason)
	held()

	req := transcriptionRequest(nil)
	req.AudioDigest = fits
	a := f.provider.StartTranscription(ctx, caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("a recording within the share: %+v", a)
	}
	drainTranscription(t, f.provider, caller, a.Operation, 0)
	f.provider.runs.Wait()
	release, err := f.provider.requests.Take(listen.CallerOf(peer), share)
	if err != nil {
		t.Fatalf("the finished call still holds its recording in the share: %v", err)
	}
	release()
}

// A 30 MiB recording reaches a hosted transcription host whole: no size of
// ours stands between a stored input and the host, only the caller's share.
// Before, transcription refused a recording over 16 MiB content:too-large.
func TestA30MiBRecordingReachesTheHost(t *testing.T) {
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(256 << 20))
	store, err := storage.NewContentStore("recordings", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f, _ := transcriptionFixture(t, func(c *Config) {
		c.ResolveContent = func(ctx context.Context, _ Subject, digest string, limit int64) ([]byte, ContentOutcome) {
			data, status := storageService.ReadAuthorizedCharged(ctx, store, func(context.Context, string) error { return nil }, digest, limit, ChargeOf(ctx))
			if status != "read" {
				return nil, ContentUnavailable
			}
			return data, ContentResolved
		}
	})
	const size = 30 << 20
	req := transcriptionRequest(nil)
	req.AudioDigest = storedRecording(t, store, size, true)
	ctx := WithPeer(WithRoute(t.Context(), RouteWindow, "fixture"), &identity.Peer{})
	a := f.provider.StartTranscription(ctx, caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("a 30 MiB recording: %+v", a)
	}
	if _, end := drainTranscription(t, f.provider, caller, a.Operation, 0); end.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("end %+v", end)
	}
	posts := f.up.posts()
	if len(posts) != 1 || len(posts[0].body) < size {
		t.Fatalf("the host received %d posts; the recording did not arrive whole", len(posts))
	}
}
