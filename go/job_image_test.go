package inference

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	job "github.com/openabstractions/abstraction-job/go"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	router "github.com/openabstractions/abstraction-router/go"
	storage "github.com/openabstractions/abstraction-storage/go"
	storageService "github.com/openabstractions/abstraction-storage/go/service"
)

const testImageModel = "sdxl-turbo"

// fakeImageProvider is a native image provider such as pytorch-image: it
// serves image@1 and its content reader on one authenticated endpoint. Every
// operation reports progress and then, unless hold is set, its images and
// its end; a cancelled operation ends cancelled.
type fakeImageProvider struct {
	mu               sync.Mutex
	store            *storage.ContentStore
	images           [][]byte
	hold             bool
	stall            <-chan struct{}
	loadFinished     <-chan struct{}
	stopUnconfirmed  bool
	stopEndReady     <-chan struct{}
	endedUnavailable bool
	resultBeforeStop bool
	pagedResults     bool
	// failedClaim ends unavailable with output:unavailable, counting the
	// requested pictures without delivering any.
	failedClaim bool
	starts      []wire.ImageRequest
	cancels     []string
	observed    map[string]int
	counts      map[string]int64
	cancelled   map[string]bool
}

func (f *fakeImageProvider) Start(request wire.ImageRequest) (wire.Admission, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts = append(f.starts, request)
	operation := fmt.Sprintf("image-%d", len(f.starts))
	f.counts[operation] = request.Count
	return wire.Admission{Outcome: wire.StartOutcomeAccepted, Operation: operation, RetentionMs: 60000}, nil
}

func (f *fakeImageProvider) Observe(operation string, cursor, maxDeltas, _, _ int64) (wire.DeltaPage, error) {
	if f.stall != nil {
		<-f.stall
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	count, known := f.counts[operation]
	if !known {
		return wire.DeltaPage{Outcome: wire.PageOutcomeUnknown, Deltas: []wire.Delta{}, Next: cursor}, nil
	}
	f.observed[operation]++
	sampling := wire.Delta{Kind: wire.DeltaKindImageProgress, ImageProgress: &wire.ImageProgress{Percent: 40, Message: "sampling"}}
	deltas := []wire.Delta{sampling}
	if f.loadFinished != nil {
		// An older PyTorch producer reports a nominal one percent during load.
		deltas = []wire.Delta{{Kind: wire.DeltaKindImageProgress, ImageProgress: &wire.ImageProgress{Percent: 1, Message: "loading model"}}}
		select {
		case <-f.loadFinished:
			deltas = append(deltas, sampling)
		default:
		}
	}
	end := func(reply wire.ImageReply) {
		reply.Host, reply.Model = "image-provider", testImageModel
		deltas = append(deltas, wire.Delta{Kind: wire.DeltaKindEnd, ImageEnd: &reply})
	}
	switch {
	case f.cancelled[operation] && f.stopUnconfirmed:
		if f.stopEndReady != nil {
			ready := false
			select {
			case <-f.stopEndReady:
				ready = true
			default:
			}
			if !ready {
				break
			}
		}
		if f.resultBeforeStop {
			delivery := wire.Delivery{Digest: "sha256:" + strings.Repeat("a", 64), MediaType: "image/png", Size: 1, Location: "local"}
			deltas = append(deltas, wire.Delta{Kind: wire.DeltaKindImageResult, ImageResult: &wire.ImageResult{Delivery: delivery}})
			if f.pagedResults {
				maxDeltas = 1
			}
		}
		end(wire.ImageReply{Outcome: wire.ReplyOutcomeUnavailable, Reason: engineStopUnconfirmed, Deliveries: []wire.Delivery{}})
	case f.cancelled[operation] && f.endedUnavailable:
		end(wire.ImageReply{Outcome: wire.ReplyOutcomeUnavailable, Reason: "native:unreachable", Deliveries: []wire.Delivery{}})
	case f.cancelled[operation]:
		end(wire.ImageReply{Outcome: wire.ReplyOutcomeCancelled, Reason: "cancel", Deliveries: []wire.Delivery{}})
	case f.failedClaim:
		end(wire.ImageReply{Outcome: wire.ReplyOutcomeUnavailable, Reason: "output:unavailable", Images: count, Deliveries: []wire.Delivery{}})
	case !f.hold:
		var deliveries []wire.Delivery
		for i := int64(0); i < count; i++ {
			data := f.images[i]
			sum := sha256.Sum256(data)
			digest := "sha256:" + hex.EncodeToString(sum[:])
			if _, stored := f.store.Find(digest); !stored {
				ref, err := f.store.Place(digest, int64(len(data)))
				if err != nil {
					return wire.DeltaPage{}, err
				}
				if err := os.WriteFile(f.store.Path(ref), data, 0o600); err != nil {
					return wire.DeltaPage{}, err
				}
				if err := f.store.Commit(ref); err != nil {
					return wire.DeltaPage{}, err
				}
			}
			delivery := wire.Delivery{Digest: digest, MediaType: "image/png", Size: int64(len(data)), Location: "local"}
			deliveries = append(deliveries, delivery)
			deltas = append(deltas, wire.Delta{Kind: wire.DeltaKindImageResult, ImageResult: &wire.ImageResult{Index: i, Delivery: delivery}})
		}
		end(wire.ImageReply{Outcome: wire.ReplyOutcomeCompleted, Deliveries: deliveries, Images: count})
	}
	page := wire.DeltaPage{Outcome: wire.PageOutcomePage, Deltas: []wire.Delta{}, Next: cursor}
	for i := cursor; i < int64(len(deltas)) && int64(len(page.Deltas)) < maxDeltas; i++ {
		delta := deltas[i]
		delta.Sequence = i
		page.Deltas = append(page.Deltas, delta)
		page.Next = i + 1
		page.AtEnd = delta.Kind == wire.DeltaKindEnd
	}
	return page, nil
}

func (f *fakeImageProvider) Cancel(operation string) (wire.Cancellation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancels = append(f.cancels, operation)
	if _, known := f.counts[operation]; !known {
		return wire.Cancellation{Outcome: wire.CancelOutcomeUnknown}, nil
	}
	f.cancelled[operation] = true
	if f.stopUnconfirmed {
		return wire.Cancellation{Outcome: wire.CancelOutcomeUnavailable}, nil
	}
	if f.endedUnavailable {
		unavailable := wire.ReplyOutcomeUnavailable
		return wire.Cancellation{Outcome: wire.CancelOutcomeEnded, ReplyOutcome: &unavailable}, nil
	}
	cancelled := wire.ReplyOutcomeCancelled
	return wire.Cancellation{Outcome: wire.CancelOutcomeCancelled, ReplyOutcome: &cancelled}, nil
}

// serveFakeImageProvider listens on a native endpoint with Program proof and
// serves image@1 beside the provider's content reader.
func serveFakeImageProvider(t *testing.T, f *fakeImageProvider) string {
	t.Helper()
	if err := identity.CanEver(listen.Program); err != nil {
		t.Skip(err)
	}
	store, err := storage.NewContentStore("image-provider", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f.store, f.observed, f.counts, f.cancelled = store, map[string]int{}, map[string]int64{}, map[string]bool{}
	allow := func(context.Context, *identity.Peer, string) error { return nil }
	content, err := storageService.NewComponent(store, allow)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := videoEndpoint(t)
	if err := listenFakeProvider(t, &wire.ImageDispatcher{Handler: f}, content, endpoint); err != nil {
		t.Fatal(err)
	}
	return endpoint
}

func submitImageBatch(t *testing.T, v *videoRuntime, key string, count int64) (acceptance.Submission, acceptance.AcceptanceResult) {
	t.Helper()
	return v.submitJob(t, key, jobwire.Request{Profile: jobwire.ProfileImageBatch, Image: jobwire.ImageRequest{
		Model: testImageModel, Mode: jobwire.ModeGenerate, Prompt: "a lighthouse at dusk", Size: "512x512", Count: count,
		Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeLocalOnly}, Extensions: map[string]string{}}})
}

// A durable local image batch routed to a native image provider (pytorch,
// lemonade, thenoise) runs through its image@1 service: the provider
// receives the job's model, prompt, size and count, and the job completes
// with every image copied into the caller's store. On 2026-11-10 OpenCode's
// oa_inference_job_submit was refused host:unsupported, because durable
// jobs reached only native video providers and Replicate.
func TestNativeImageJobCompletesThroughProviderImageService(t *testing.T) {
	fake := &fakeImageProvider{images: [][]byte{testPNG, []byte("\x89PNG\r\n\x1a\nsecond")}}
	v := newNativeJobRuntime(t, "image-provider", serveFakeImageProvider(t, fake), testImageModel, router.ProfileImage, nil, nil)
	submission, accepted := submitImageBatch(t, v, "image-complete", 2)
	if accepted.Receipt == nil {
		t.Fatalf("submit %+v", accepted)
	}
	v.run(t)
	final := waitDurable(t, v.jobs.BindOperations("caller-scope"), submission.Identity, true)
	if final.State != acceptance.WorkStateComplete {
		t.Fatalf("final %+v failure %+v", final, final.Failure)
	}
	read, err := v.jobs.BindOperations("caller-scope").ReadResult(submission.Identity, 0, 65536)
	if err != nil || read.Chunk == nil {
		t.Fatalf("result %+v %v", read, err)
	}
	document, err := jobwire.Decode(read.Chunk.Data)
	if err != nil || document.Result == nil || len(document.Result.Deliveries) != 2 || document.Result.Host != "image-provider" {
		t.Fatalf("result document %+v %v", document, err)
	}
	for i, delivery := range document.Result.Deliveries {
		sum := sha256.Sum256(fake.images[i])
		if delivery.Digest != "sha256:"+hex.EncodeToString(sum[:]) || delivery.MediaType != "image/png" || delivery.Location != "local" || delivery.Size != int64(len(fake.images[i])) {
			t.Fatalf("delivery %d %+v", i, delivery)
		}
	}
	v.mu.Lock()
	committed := v.committed
	v.mu.Unlock()
	if len(committed) != 2 || !bytes.Equal(committed[0], fake.images[0]) || !bytes.Equal(committed[1], fake.images[1]) {
		t.Fatalf("caller store received %d outputs", len(committed))
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.starts) != 1 {
		t.Fatalf("provider saw %d starts", len(fake.starts))
	}
	sent := fake.starts[0]
	if sent.Model != testImageModel || sent.Prompt != "a lighthouse at dusk" || sent.Size != "512x512" || sent.Count != 2 || sent.Mode != wire.ImageModeGenerate || sent.Credential != "" {
		t.Fatalf("provider received %+v", sent)
	}
}

func TestNativeImageJobReportsLoadingUntilGenerationProgress(t *testing.T) {
	loadFinished := make(chan struct{})
	fake := &fakeImageProvider{hold: true, loadFinished: loadFinished, images: [][]byte{testPNG}}
	v := newNativeJobRuntime(t, "image-provider", serveFakeImageProvider(t, fake), testImageModel, router.ProfileImage, nil, nil)
	submission, accepted := submitImageBatch(t, v, "image-loading", 1)
	if accepted.Receipt == nil {
		t.Fatalf("submit %+v", accepted)
	}
	v.run(t)
	operations := v.jobs.BindOperations("caller-scope")
	for _, stage := range []struct {
		waiting     string
		done, total int64
	}{{"model:loading", 0, 0}, {"", 40, 100}} {
		v.awaitWaiting(t, submission.Identity, stage.waiting)
		observed, err := operations.ObserveWork(submission.Identity)
		snapshot := observed.Snapshot
		if err != nil || snapshot == nil || snapshot.State != acceptance.WorkStateRunning ||
			snapshot.Waiting != stage.waiting || snapshot.Progress.Done != stage.done || snapshot.Progress.Total != stage.total {
			t.Fatalf("snapshot %+v (%v), want progress %d/%d and waiting %q", snapshot, err, stage.done, stage.total, stage.waiting)
		}
		if stage.waiting == "model:loading" {
			close(loadFinished)
		}
	}
	fake.mu.Lock()
	fake.hold = false
	fake.mu.Unlock()
	final := waitDurable(t, operations, submission.Identity, true)
	if final.State != acceptance.WorkStateComplete || final.Waiting != "" {
		t.Fatalf("final %+v", final)
	}
}

// Cancelling a running image job cancels the provider's operation once and
// ends the job cancelled.
func TestNativeImageJobCancelReachesProvider(t *testing.T) {
	checkNativeImageJobCancel(t, &fakeImageProvider{hold: true})
}

func TestNativeImageJobRecordsUnconfirmedStopWithoutResending(t *testing.T) {
	checkNativeImageJobCancel(t, &fakeImageProvider{hold: true, stopUnconfirmed: true})
}

func TestNativeImageJobRereadsRetainedStopUntilTerminalWrite(t *testing.T) {
	t.Run("unconfirmed stop", func(t *testing.T) { checkNativeImageJobRetainedWrite(t, true) })
	t.Run("confirmed cancellation", func(t *testing.T) { checkNativeImageJobRetainedWrite(t, false) })
}

func checkNativeImageJobRetainedWrite(t *testing.T, unconfirmed bool) {
	t.Helper()
	stopEndReady := make(chan struct{})
	fake := &fakeImageProvider{hold: true, stopUnconfirmed: unconfirmed, stopEndReady: stopEndReady}
	rereading, standingMode, standingChecks := false, "", 0
	v := newNativeJobRuntime(t, "image-provider", serveFakeImageProvider(t, fake), testImageModel, router.ProfileImage, nil, func(cfg *Config) {
		cfg.Admit = func(context.Context, *router.Host, string) (string, bool) {
			t.Error("the accepted native operation tried to activate an engine")
			return "fixture:no-activation", false
		}
		decide, prepare := cfg.Decide, cfg.PrepareContentWrite
		cfg.Decide = func(ctx context.Context, subject Subject, action, resource string) (string, error) {
			if rereading {
				t.Error("retained read attempted a Start-time decision")
				return "not_permitted", nil
			}
			return decide(ctx, subject, action, resource)
		}
		cfg.PrepareContentWrite = func(ctx context.Context, subject Subject, profile, media string, bytes int64) (ContentCommitter, ContentOutcome) {
			if rereading {
				t.Error("retained read attempted output preparation")
				return nil, ContentForbidden
			}
			return prepare(ctx, subject, profile, media, bytes)
		}
		cfg.AskInput = func(context.Context, Subject, string) {
			t.Error("retained native operation attempted an input Ask")
		}
		cfg.Apply = func(context.Context, Subject, string, string, string) (map[string]string, string) {
			t.Error("retained native operation attempted credential acquisition")
			return nil, "not_permitted"
		}
		cfg.Standing = func(_ context.Context, subject Subject, host, credential string) (string, error) {
			standingChecks++
			if !rereading || subject.Account != caller.Account || subject.Program != caller.Program || host != "image-provider" || credential != "" {
				t.Errorf("incorrect retained standing: subject=%+v host=%q credential=%q", subject, host, credential)
			}
			switch standingMode {
			case "withheld":
				return "rights:denied", nil
			case "unknown":
				return "", errors.New("fixture: standing unavailable")
			default:
				return "", nil
			}
		}
	})
	request := jobwire.Request{Profile: jobwire.ProfileImageBatch, Image: jobwire.ImageRequest{
		Model: testImageModel, Mode: jobwire.ModeGenerate, Prompt: "a lighthouse", Size: "512x512", Count: 1,
		Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeLocalOnly}}}
	const key = "retained-native-image"
	prepared, _, err := v.execution.PrepareScoped("caller-scope", key, InferenceJobKind,
		jobwire.Encode(&jobwire.Document{Request: &request}), []string{RecoverableUpstreamGuarantee})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	id, err := store.Submit(job.Record{ID: key, Kind: InferenceJobKind, State: job.StatePending, Spec: prepared})
	if err != nil {
		t.Fatal(err)
	}
	v.execution.SetOperationSubjectResolver(func(_ context.Context, operation, scope, credential string) (Subject, ContentOutcome) {
		if operation != id || scope != "caller-scope" || credential != "" {
			t.Errorf("incorrect retained subject lookup: %q %q %q", operation, scope, credential)
			return Subject{}, ContentUnavailable
		}
		return caller, ContentResolved
	})
	claim := func(owner string) *job.Record {
		t.Helper()
		held, err := store.Claim(id, owner, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return held
	}
	host := v.execution.pinnedHost("image-provider")
	if host == nil {
		t.Fatal("fixture's accepted route is absent")
	}
	backend := nativeImageJobBackend{}
	started, err := backend.Submit(t.Context(), durableJobSubmission{
		host: host, model: testImageModel, operation: id, request: request, program: caller.Program})
	if err != nil || started.State != durableJobRunning || started.Handle != "image-1" {
		t.Fatalf("native Start: %+v, %v", started, err)
	}
	held := claim("initial")
	if _, err := store.Update(id, held.Lease.Epoch, func(record *job.Record) error {
		record.State = job.StateRunning
		return record.SetCheckpoint(inferenceJobCheckpoint{Phase: "submitted", Host: host.Name,
			Binding: inferenceHostBinding(host), Model: testImageModel, Adapter: "native", Handle: started.Handle})
	}); err != nil {
		t.Fatal(err)
	}
	held, err = store.SetIntent(id, job.WantCancel, "caller-scope")
	if err != nil {
		t.Fatal(err)
	}
	assertWaiting := func(state job.State) {
		t.Helper()
		record, err := store.Load(id)
		if err != nil {
			t.Fatal(err)
		}
		var saved inferenceJobCheckpoint
		if err := record.DecodeCheckpoint(&saved); err != nil || record.State != state ||
			record.Wants() != job.WantCancel || saved.Waiting != nativeImageCancelWaiting || saved.Handle != started.Handle {
			t.Fatalf("retained wait changed: state=%s want=%s intent=%s checkpoint=%+v err=%v",
				record.State, state, record.Wants(), saved, err)
		}
	}
	failAfter := 2 // The first write marks Cancel, the second writes the terminal state.
	if unconfirmed {
		if err := v.execution.execute(t.Context(), store, held); err != nil {
			t.Fatal(err)
		}
		assertWaiting(job.StatePending)
		close(stopEndReady)
		rereading = true
		held = claim("failed-writer")
		failAfter = 1 // Only the terminal write remains on this readback.
	}

	// The first terminal write fails after the exact end was read. A new
	// holder must be able to read it again with the same operation handle.
	cut := &failingCheckpointStore{Store: store, failAfter: failAfter}
	if err := v.execution.execute(t.Context(), cut, held); !errors.Is(err, io.ErrUnexpectedEOF) || cut.failAfter != 0 {
		t.Fatalf("the terminal write was not stopped: %v", err)
	}
	rereading = true
	assertWaiting(job.StateRunning)
	if err := store.Release(id, held.Lease.Epoch); err != nil {
		t.Fatal(err)
	}
	store, err = job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	assertWaiting(job.StatePending)
	for _, mode := range []string{"withheld", "unknown"} {
		standingMode = mode
		if err := v.execution.execute(t.Context(), store, claim(mode)); err != nil {
			t.Fatal(err)
		}
		assertWaiting(job.StatePending)
	}
	standingMode = ""
	if err := v.execution.execute(t.Context(), store, claim("final-writer")); err != nil {
		t.Fatal(err)
	}
	record, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	wantState, wantFailure, wantReads, wantStanding := job.StateCancelled, "", 1, 3
	if unconfirmed {
		wantState, wantFailure, wantReads, wantStanding = job.StateFailed, engineStopUnconfirmed, 4, 4
	}
	var finished inferenceJobCheckpoint
	if err := record.DecodeCheckpoint(&finished); err != nil || record.State != wantState ||
		record.Error != wantFailure || record.Wants() != job.WantCancel ||
		finished.Handle != started.Handle || finished.Failure != wantFailure || finished.Waiting != "" || finished.Result != nil {
		t.Fatalf("terminal retained read changed: state=%s intent=%s checkpoint=%+v err=%v",
			record.State, record.Wants(), finished, err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.starts) != 1 || len(fake.cancels) != 1 || fake.cancels[0] != started.Handle || fake.observed[started.Handle] != wantReads {
		t.Fatalf("dispatch replay or missing observation: starts=%d cancels=%v observations=%v",
			len(fake.starts), fake.cancels, fake.observed)
	}
	if standingChecks != wantStanding {
		t.Fatalf("current standing checked %d times, want %d", standingChecks, wantStanding)
	}
}

func TestNativeImageJobRetainsOrdinaryEndedCancellation(t *testing.T) {
	checkNativeImageJobCancel(t, &fakeImageProvider{hold: true, endedUnavailable: true})
}

func checkNativeImageJobCancel(t *testing.T, fake *fakeImageProvider) {
	t.Helper()
	v := newNativeJobRuntime(t, "image-provider", serveFakeImageProvider(t, fake), testImageModel, router.ProfileImage, nil, nil)
	submission, accepted := submitImageBatch(t, v, "image-cancel", 1)
	if accepted.Receipt == nil {
		t.Fatalf("submit %+v", accepted)
	}
	v.run(t)
	operations := v.jobs.BindOperations("caller-scope")
	deadline := time.Now().Add(5 * time.Second)
	for {
		observed, err := operations.ObserveWork(submission.Identity)
		if err == nil && observed.Snapshot != nil && observed.Snapshot.Progress.Done == 40 && observed.Snapshot.Progress.Total == 100 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the provider's progress never reached the snapshot: %+v", observed.Snapshot)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if result, err := v.jobs.Bind("caller-scope").CancelWork(submission.Identity); err != nil || result.Outcome != acceptance.CancellationOutcomeRequested {
		t.Fatalf("cancel %+v %v", result, err)
	}
	final := waitDurable(t, operations, submission.Identity, true)
	if fake.stopUnconfirmed {
		if final.State != acceptance.WorkStateFailed || final.Failure == nil || final.Failure.Message != engineStopUnconfirmed ||
			!final.CancellationRequested || final.Waiting != "" {
			t.Fatalf("unconfirmed job %+v, failure %+v", final, final.Failure)
		}
	} else if final.State != acceptance.WorkStateCancelled {
		t.Fatalf("final %+v", final)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.cancels) != 1 || fake.cancels[0] != "image-1" || len(fake.starts) != 1 {
		t.Fatalf("provider cancels %v, starts %d", fake.cancels, len(fake.starts))
	}
}

// TestNativeImageJobPollEndsWithinItsLease: a native image provider that
// takes a poll and never answers holds it for one lease. The job then waits
// as for any unanswered upstream.
func TestNativeImageJobPollEndsWithinItsLease(t *testing.T) {
	stall := make(chan struct{})
	fake := &fakeImageProvider{hold: true, stall: stall}
	endpoint := serveFakeImageProvider(t, fake)
	t.Cleanup(func() { close(stall) })
	v := newNativeJobRuntime(t, "image-provider", endpoint, testImageModel, router.ProfileImage, nil, nil)
	v.execution.leaseTTL = time.Second
	submission, accepted := submitImageBatch(t, v, "image-stalled-poll", 1)
	if accepted.Receipt == nil {
		t.Fatalf("submit %+v", accepted)
	}
	v.run(t)
	operations := v.jobs.BindOperations("caller-scope")
	poll := time.NewTicker(5 * time.Millisecond)
	defer poll.Stop()
	for {
		observed, err := operations.ObserveWork(submission.Identity)
		if err == nil && observed.Snapshot != nil && observed.Snapshot.Waiting == "upstream:unavailable" {
			return
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("the stalled poll never ended: %+v %v", observed.Snapshot, err)
		case <-poll.C:
		}
	}
}

func TestNativeImageJobPollRejectsUnconfirmedStopAfterResult(t *testing.T) {
	for _, paged := range []bool{false, true} {
		name := "same page"
		if paged {
			name = "earlier page"
		}
		t.Run(name, func(t *testing.T) {
			fake := &fakeImageProvider{hold: true, stopUnconfirmed: true, resultBeforeStop: true, pagedResults: paged}
			v := newNativeJobRuntime(t, "image-provider", serveFakeImageProvider(t, fake), testImageModel, router.ProfileImage, nil, nil)
			a, err := fake.Start(wire.ImageRequest{Count: 1})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fake.Cancel(a.Operation); err != nil {
				t.Fatal(err)
			}
			host := v.execution.pinnedHost("image-provider")
			backend := nativeImageJobBackend{}
			status, err := backend.Poll(t.Context(), host, a.Operation, jobwire.Request{Image: jobwire.ImageRequest{Count: 1}}, nil)
			if err != nil || status.State != durableJobFailed || status.Reason != "native:terminal" || len(status.Outputs) != 0 {
				t.Fatalf("inconsistent image end was accepted: status=%+v err=%v", status, err)
			}
		})
	}
}

// A provider's failed reply that also counts pictures it never delivered
// fails with the provider's own reason.
func TestNativeImageFailureKeepsTheProviderReason(t *testing.T) {
	fake := &fakeImageProvider{failedClaim: true}
	v := newNativeJobRuntime(t, "image-provider", serveFakeImageProvider(t, fake), testImageModel, router.ProfileImage, nil, nil)
	a, err := fake.Start(wire.ImageRequest{Count: 1})
	if err != nil {
		t.Fatal(err)
	}
	status, err := nativeImageJobBackend{}.Poll(t.Context(), v.execution.pinnedHost("image-provider"), a.Operation, jobwire.Request{Image: jobwire.ImageRequest{Count: 1}}, nil)
	if err != nil || status.State != durableJobFailed || !strings.Contains(status.Reason, "output:unavailable") || len(status.Outputs) != 0 {
		t.Fatalf("failed reply: status=%+v err=%v", status, err)
	}
	direct, ok := providerFailure(wire.ImageReply{Outcome: wire.ReplyOutcomeUnavailable, Reason: "output:unavailable", Images: 1}, false)
	if !ok || direct.Reason != "output:unavailable" || direct.Images != 0 {
		t.Fatalf("synchronous failed reply = %+v %v", direct, ok)
	}
}

// A job no backend serves on the picked host is still refused: a video job
// for a model a native image provider lists finds no video host, and the
// image host the router picks serves image batches only.
func TestNativeImageProviderRefusesAVideoJob(t *testing.T) {
	fake := &fakeImageProvider{}
	v := newNativeJobRuntime(t, "image-provider", serveFakeImageProvider(t, fake), testImageModel, router.ProfileImage, nil, nil)
	_, refused := v.submitJob(t, "image-video", jobwire.Request{Profile: jobwire.ProfileVideo, DurationMs: 2000, Image: jobwire.ImageRequest{
		Model: testImageModel, Mode: jobwire.ModeGenerate, Prompt: "a lighthouse at dusk", Size: "512x512", Count: 1,
		Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeLocalOnly}, Extensions: map[string]string{}}})
	if refused.Outcome != acceptance.AcceptanceOutcomeInvalid || refused.Reason != "host:unsupported" || refused.Receipt != nil {
		t.Fatalf("refused %+v, want invalid host:unsupported", refused)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.starts) != 0 {
		t.Fatalf("provider saw %d starts", len(fake.starts))
	}
}
