package inference

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	job "github.com/openabstractions/abstraction-job/go"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	router "github.com/openabstractions/abstraction-router/go"
)

// A job that waits for a slot at its server holds none of its inputs: the
// picture it read leaves memory and its caller's share until the job is
// planned again with the slot held. Before, the waiting plan kept the
// picture, uncounted, for as long as the server stayed busy.
func TestAJobWaitingForItsServerHoldsNoInput(t *testing.T) {
	backend := newHostGatedBackend("replicate")
	fixture := newDispatchFixture(t, backend)
	fixture.execution.SetHostConcurrency(1, 1)
	const stored = 3 << 20
	share := fixture.provider.requests.CallerShareBytes()
	picture := func() []byte {
		data := make([]byte, stored)
		copy(data, testPNG)
		return data
	}
	sum := sha256.Sum256(picture())
	digest := "sha256:" + hex.EncodeToString(sum[:])
	var resolved, dropped atomic.Int64
	fixture.provider.cfg.ResolveContent = func(ctx context.Context, _ Subject, got string, _ int64) ([]byte, ContentOutcome) {
		if got != digest {
			return nil, ContentUnknown
		}
		if charge := ChargeOf(ctx); charge != nil && charge(stored) != nil {
			return nil, ContentUnavailable
		}
		data := picture()
		resolved.Add(1)
		runtime.SetFinalizer(&data[0], func(*byte) { dropped.Add(1) })
		return data, ContentResolved
	}
	document := &jobwire.Document{Request: &jobwire.Request{Profile: jobwire.ProfileVideo, DurationMs: 8000, Image: jobwire.ImageRequest{
		Model: "black-forest-labs/flux-schnell", Mode: jobwire.ModeEdit, Prompt: "the lighthouse at night", Size: "1024x1024", Count: 1,
		ImageDigest: digest, ImageMediaType: "image/png",
		Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeHostedAllowed}, Credential: "replicate", Extensions: map[string]string{},
	}}}
	// Replicate generates only: an edit for it is refused before it is
	// accepted. An OpenAI-compatible host edits.
	if outcome, reason := fixture.execution.CheckAdmissionForSubject(context.Background(), "caller-scope", InferenceJobKind, jobwire.Encode(document),
		[]string{RecoverableUpstreamGuarantee}, caller, nil); outcome != acceptance.AcceptanceOutcomeInvalid || reason != "host:unsupported" {
		t.Fatalf("an edit for a host that only generates: %s %q", outcome, reason)
	}
	for _, host := range fixture.provider.cfg.Router.Hosts() {
		if host.Name == "replicate" {
			host.Wire = router.WireOpenAICompatible
		}
	}
	if outcome, reason := fixture.execution.CheckAdmissionForSubject(context.Background(), "caller-scope", InferenceJobKind, jobwire.Encode(document),
		[]string{RecoverableUpstreamGuarantee}, caller, nil); outcome != acceptance.AcceptanceOutcomeAccepted {
		t.Fatalf("an edit for a host that edits: %s %q", outcome, reason)
	}
	read := resolved.Load()

	store := job.NewMemoryStore()
	stop := serveDispatch(t, fixture, store)
	submitDispatchJob(t, fixture, store, "first", "replicate")
	waitPolling(t, backend, "replicate")

	prepared, _, err := fixture.execution.PrepareScoped("caller-scope", "waiting", InferenceJobKind, jobwire.Encode(document), []string{RecoverableUpstreamGuarantee})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Submit(job.Record{ID: "waiting", Kind: InferenceJobKind, State: job.StatePending, Spec: prepared}); err != nil {
		t.Fatal(err)
	}
	waitRecord(t, store, "waiting", "host:busy", func(_ *job.Record, c inferenceJobCheckpoint) bool { return c.Waiting == hostBusyWaiting })
	if resolved.Load() == read {
		t.Fatal("the waiting job never read its picture")
	}
	deadline := time.Now().Add(dispatchFailsafe)
	for dropped.Load() < resolved.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("the waiting job still holds its picture: %d read, %d dropped", resolved.Load(), dropped.Load())
		}
		runtime.GC()
		time.Sleep(time.Millisecond)
	}
	release, err := fixture.provider.requests.Take(listen.CallerOf(&identity.Peer{}), share)
	if err != nil {
		t.Fatalf("the waiting job still holds its charge: %v", err)
	}
	release()
	backend.open("replicate")
	waitRecord(t, store, "first", "completion", complete)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}
