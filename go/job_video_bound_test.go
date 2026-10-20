package inference

import (
	"bytes"
	"context"
	"testing"

	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	"github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// TestNativeVideoJobStoresClipOverImageBound: a clip one byte above the
// 64 MiB image output bound completes and is committed to the content store
// under the digest the job result names.
func TestNativeVideoJobStoresClipOverImageBound(t *testing.T) {
	clip := make([]byte, (64<<20)+1)
	copy(clip, testWebM)
	fake := &fakeVideoProvider{result: clip, media: "video/webm"}
	v := newVideoRuntime(t, serveFakeVideoProvider(t, fake), nil)
	image := jobwire.ImageRequest{Mode: jobwire.ModeGenerate, Model: testVideoModel, Prompt: "a long shot", Size: "832x480", Count: 1,
		Extensions: map[string]string{}, Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeLocalOnly}}
	submission, accepted := v.submitJob(t, "video-large", jobwire.Request{Profile: jobwire.ProfileVideo, DurationMs: 30000, Image: image})
	if accepted.Receipt == nil {
		t.Fatalf("submit %+v", accepted)
	}
	v.run(t)
	final := v.waitVideo(t, submission.Identity)
	if final.State != acceptance.WorkStateComplete {
		t.Fatalf("final %+v failure %+v", final, final.Failure)
	}
	read, err := v.jobs.BindOperations("caller-scope").ReadResult(submission.Identity, 0, 65536)
	if err != nil || read.Chunk == nil {
		t.Fatalf("result %+v %v", read, err)
	}
	document, err := jobwire.Decode(read.Chunk.Data)
	if err != nil || document.Result == nil || len(document.Result.Deliveries) != 1 || document.Result.Deliveries[0].Size != int64(len(clip)) {
		t.Fatalf("document %+v %v", document, err)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.committed) != 1 || !bytes.Equal(v.committed[0], clip) {
		t.Fatalf("committed %d clips", len(v.committed))
	}
}

// TestNativeVideoJobTooLargeRefusedBeforeStart: a clip whose estimate passes
// the video bound, or that the content store reports it cannot hold, is
// refused at Submit and the provider never receives Start.
func TestNativeVideoJobTooLargeRefusedBeforeStart(t *testing.T) {
	for _, c := range []struct {
		name   string
		adjust func(*Config)
	}{
		{"over-bound", func(cfg *Config) { cfg.MaxVideoOutputBytes = 128 << 20 }},
		{"store-full", func(cfg *Config) {
			cfg.PrepareContentWrite = func(context.Context, Subject, string, string, int64) (ContentCommitter, ContentOutcome) {
				return nil, ContentTooLarge
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := &fakeVideoProvider{}
			v := newVideoRuntimeWith(t, serveFakeVideoProvider(t, fake), nil, c.adjust)
			image := jobwire.ImageRequest{Mode: jobwire.ModeGenerate, Model: testVideoModel, Prompt: "a long shot", Size: "832x480", Count: 1,
				Extensions: map[string]string{}, Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeLocalOnly}}
			_, refused := v.submitJob(t, "video-too-large", jobwire.Request{Profile: jobwire.ProfileVideo, DurationMs: 600000, Image: image})
			if refused.Receipt != nil || refused.Outcome != acceptance.AcceptanceOutcomeInvalid || refused.Reason != "output:too_large" {
				t.Fatalf("submit %+v", refused)
			}
			if starts, _ := fake.counts(); starts != 0 {
				t.Fatalf("starts %d", starts)
			}
		})
	}
}
