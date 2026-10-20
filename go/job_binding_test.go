package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	job "github.com/openabstractions/abstraction-job/go"
	router "github.com/openabstractions/abstraction-router/go"
)

func TestInferenceJobLegacyUnboundKeepsSavedWork(t *testing.T) {
	for _, condition := range []string{"same name", "missing", "disabled", "changed key", "missing name and model"} {
		for _, phase := range []string{"submitting", "submitted"} {
			t.Run(condition+"/"+phase, func(t *testing.T) {
				sent := time.Unix(1_800_000_000, 0).UTC()
				lost := sent.Add(time.Minute)
				pin := inferenceJobCheckpoint{
					Phase: phase, Host: "recorded", Model: "fixture/model", Adapter: "replicate", SentMs: sent.UnixMilli(),
					HostLostMs: lost.UnixMilli(), Replanned: true, Restarted: true, Waiting: "host:unavailable",
				}
				if phase == "submitted" {
					pin.Handle = "saved-fixture-handle"
				}
				profile := jobwire.ProfileImageBatch
				var length int64
				key := "fixture-key"
				if condition == "missing" || condition == "missing name and model" {
					key, profile, length = "", jobwire.ProfileVideo, 1000
				}
				host := router.NewHosted(pin.Host, "https://fixture.invalid", router.WireReplicatePredictions, key)
				hosts := []*router.Host{host}
				switch condition {
				case "missing":
					hosts = nil
					pin.HostLostMs = 0
				case "disabled":
					host.Chat = ""
				case "changed key":
					host.Credential = "other-key"
				case "missing name and model":
					pin.Host, pin.Model = "", ""
				}
				var effects atomic.Int32
				client := &http.Client{Transport: imageRoundTrip(func(*http.Request) (*http.Response, error) {
					effects.Add(1)
					return nil, errors.New("test: unexpected hosted request")
				})}
				routes := router.NewWithHTTPClient(client, hosts...)
				provider, err := New(Config{Router: routes, HTTP: client,
					Decide: func(context.Context, Subject, string, string) (string, error) {
						effects.Add(1)
						return "denied", nil
					},
					Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
						effects.Add(1)
						return nil, "unavailable"
					},
					Record: func(Record) { effects.Add(1) },
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = provider.Close() })
				resolve := func(context.Context, string, string) (Subject, ContentOutcome) {
					effects.Add(1)
					return caller, ContentResolved
				}
				backend := &fakeDurableBackend{}
				document := &jobwire.Document{Request: &jobwire.Request{Profile: profile, DurationMs: length, Image: jobwire.ImageRequest{
					Model: "fixture/model", Mode: jobwire.ModeGenerate, Prompt: "test image", Size: "1024x1024", Count: 1,
					Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeHostedAllowed}, Credential: key, Extensions: map[string]string{},
				}}}
				prepared, _, err := (&JobExecution{}).PrepareScoped("fixture-owner", "legacy-unbound", InferenceJobKind, jobwire.Encode(document), []string{RecoverableUpstreamGuarantee})
				if err != nil {
					t.Fatal(err)
				}
				record := job.Record{ID: "legacy-unbound", Kind: InferenceJobKind, State: job.StatePending, Spec: prepared, Progress: job.Progress{Done: 1, Total: 3}}
				if err := record.SetCheckpoint(pin); err != nil {
					t.Fatal(err)
				}
				var saved map[string]json.RawMessage
				if err := record.DecodeCheckpoint(&saved); err != nil {
					t.Fatal(err)
				}
				saved["retained_fixture_member"] = json.RawMessage(`{"value":3}`)
				if err := record.SetCheckpoint(saved); err != nil {
					t.Fatal(err)
				}
				store := job.NewMemoryStore()
				id, err := store.Submit(record)
				if err != nil {
					t.Fatal(err)
				}
				original, err := store.SetIntent(id, job.WantCancel, "fixture-owner")
				if err != nil {
					t.Fatal(err)
				}
				for _, now := range []time.Time{
					lost, lost.Add(recordedHostWait - time.Millisecond), lost.Add(recordedHostWait),
					sent.Add(requestIDWindow), sent.Add(requestIDWindow + time.Hour),
				} {
					// Use a fresh executor over the same store for each recovery.
					execution := NewJobExecution(provider, resolve, nil)
					execution.backends = []durableJobBackend{backend}
					execution.clock = func() time.Time { return now }
					held, err := store.Claim(id, "fixture-executor", time.Minute)
					if err != nil {
						t.Fatal(err)
					}
					if err := execution.execute(t.Context(), store, held); err != nil {
						t.Fatal(err)
					}
					current, err := store.Load(id)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(current.Checkpoint, original.Checkpoint) || execution.OperationWaiting(current) != "host:unbound" || current.Error != "host:unbound" {
						t.Fatalf("saved checkpoint or waiting status changed incorrectly at %s", now)
					}
					if current.ID != id || current.Kind != original.Kind || !bytes.Equal(current.Spec, original.Spec) ||
						!reflect.DeepEqual(current.Intent, original.Intent) || !reflect.DeepEqual(current.Progress, original.Progress) ||
						current.State != job.StatePending || current.Lease.Owner != "" || current.Lease.Epoch != held.Lease.Epoch {
						t.Fatal("saved job or lease changed outside the normal waiting release")
					}
					if execution.resendWait(id) != waitingRetryDelay {
						t.Fatal("unbound job lost its waiting backoff")
					}
				}
				if effects.Load() != 0 || backend.submits+backend.polls+backend.reconciles+backend.cancels != 0 {
					t.Fatal("unbound job caused admission, credential, upstream or attempt effects")
				}
			})
		}
	}
}

func TestInferenceJobUnboundWaitingProjection(t *testing.T) {
	const previous = "host:unavailable"
	for _, test := range []struct {
		name, reason, phase, binding, want string
		state                              job.State
	}{
		{"unbound waiting", "host:unbound", "submitting", "", "host:unbound", job.StatePending},
		{"unbound claimed", "host:unbound", "submitted", "", "host:unbound", job.StateRunning},
		{"before unbound settlement", "", "submitted", "", previous, job.StatePending},
		{"unrelated reason", "host:busy", "submitted", "", previous, job.StatePending},
		{"new job", "host:unbound", "", "", previous, job.StatePending},
		{"bound job", "host:unbound", "submitted", "binding", previous, job.StatePending},
		{"terminal job", "host:unbound", "submitted", "", previous, job.StateFailed},
	} {
		t.Run(test.name, func(t *testing.T) {
			record := &job.Record{Kind: InferenceJobKind, State: test.state, Error: test.reason}
			if err := record.SetCheckpoint(inferenceJobCheckpoint{Phase: test.phase, Binding: test.binding, Waiting: previous}); err != nil {
				t.Fatal(err)
			}
			if got := (&JobExecution{}).OperationWaiting(record); got != test.want {
				t.Fatalf("waiting = %q, want %q", got, test.want)
			}
		})
	}
}

func TestInferenceJobRecoveryRefusesChangedBindingBeforeUpstreamAccess(t *testing.T) {
	for _, change := range []string{"endpoint", "generation", "wire", "legacy"} {
		for _, phase := range []string{"submitting", "submitted"} {
			t.Run(change+"/"+phase, func(t *testing.T) {
				backend := &fakeDurableBackend{}
				fixture := newDurableFixture(t, backend)
				host := fixture.provider.cfg.Router.Hosts()[0]
				host.BindingID = "registration-1"
				pin := inferenceJobCheckpoint{Phase: phase, Host: host.Name, Binding: inferenceHostBinding(host), Model: "owner/model", Adapter: "replicate"}
				if phase == "submitted" {
					pin.Handle = "original-operation"
				}
				replacement := *host
				want := "host:replaced"
				switch change {
				case "endpoint":
					replacement.Base = "https://replacement.invalid"
				case "generation":
					replacement.BindingID = "registration-2"
				case "wire":
					replacement.Wire = router.WireOpenAICompatible
				case "legacy":
					pin.Binding = ""
					want = "host:unbound"
				}
				fixture.provider.cfg.Router.SetHosts(&replacement)
				document := &jobwire.Document{Request: &jobwire.Request{Profile: jobwire.ProfileImageBatch, Image: jobwire.ImageRequest{
					Model: "owner/model", Mode: jobwire.ModeGenerate, Prompt: "lighthouse", Size: "1024x1024", Count: 1,
					Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeHostedAllowed}, Credential: "replicate", Extensions: map[string]string{},
				}}}
				prepared, _, err := fixture.execution.PrepareScoped("caller-scope", "recover", InferenceJobKind, jobwire.Encode(document), []string{RecoverableUpstreamGuarantee})
				if err != nil {
					t.Fatal(err)
				}
				store := job.NewMemoryStore()
				id, err := store.Submit(job.Record{ID: "recover", Kind: InferenceJobKind, State: job.StatePending, Spec: prepared})
				if err != nil {
					t.Fatal(err)
				}
				held, err := store.Claim(id, "successor", time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				held, err = store.Update(id, held.Lease.Epoch, func(record *job.Record) error { return record.SetCheckpoint(pin) })
				if err != nil {
					t.Fatal(err)
				}
				before := bytes.Clone(held.Checkpoint)
				if err := fixture.execution.execute(context.Background(), store, held); err != nil {
					t.Fatal(err)
				}
				current, err := store.Load(id)
				if err != nil {
					t.Fatal(err)
				}
				var saved inferenceJobCheckpoint
				if err := current.DecodeCheckpoint(&saved); err != nil {
					t.Fatal(err)
				}
				// A job spending a credential is never sent again to a replaced
				// server: its resend could be charged twice, so it fails
				// host:replaced (INF-G10). A legacy marker keeps waiting.
				if want == "host:replaced" {
					if current.State != job.StateFailed || saved.Failure != want || saved.Waiting != "" || saved.Handle != pin.Handle || saved.Binding != pin.Binding {
						t.Fatalf("a credentialed job on a replaced server: state %s %+v", current.State, saved)
					}
				} else if !bytes.Equal(current.Checkpoint, before) || current.Error != want || fixture.execution.OperationWaiting(current) != want {
					t.Fatalf("legacy checkpoint or waiting status changed: error %q, checkpoint %+v", current.Error, saved)
				}
				if backend.submits+backend.polls+backend.reconciles+backend.cancels != 0 || fixture.consumer != "" {
					t.Fatal("replacement received upstream work or credential application")
				}
			})
		}
	}
}

func TestInferenceJobCancellationPreservesUncertainSubmission(t *testing.T) {
	backend := &fakeDurableBackend{}
	fixture := newDurableFixture(t, backend)
	host := fixture.provider.cfg.Router.Hosts()[0]
	document := &jobwire.Document{Request: &jobwire.Request{Profile: jobwire.ProfileImageBatch, Image: jobwire.ImageRequest{
		Model: "owner/model", Mode: jobwire.ModeGenerate, Prompt: "lighthouse", Size: "1024x1024", Count: 1,
		Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeHostedAllowed}, Credential: "replicate", Extensions: map[string]string{},
	}}}
	prepared, _, err := fixture.execution.PrepareScoped("caller-scope", "uncertain-cancel", InferenceJobKind, jobwire.Encode(document), []string{RecoverableUpstreamGuarantee})
	if err != nil {
		t.Fatal(err)
	}
	store := job.NewMemoryStore()
	id, err := store.Submit(job.Record{ID: "uncertain-cancel", Kind: InferenceJobKind, State: job.StatePending, Spec: prepared})
	if err != nil {
		t.Fatal(err)
	}
	held, err := store.Claim(id, "successor", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	held, err = store.Update(id, held.Lease.Epoch, func(record *job.Record) error {
		return record.SetCheckpoint(inferenceJobCheckpoint{Phase: "submitting", Host: host.Name, Binding: inferenceHostBinding(host), Model: "owner/model", Adapter: "replicate"})
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.SetIntent(id, job.WantCancel, "caller"); err != nil {
		t.Fatal(err)
	}
	held, err = store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.execution.execute(context.Background(), store, held); err != nil {
		t.Fatal(err)
	}
	current, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	var saved inferenceJobCheckpoint
	if err := current.DecodeCheckpoint(&saved); err != nil {
		t.Fatal(err)
	}
	if current.State.Terminal() || current.Wants() != job.WantCancel || saved.Waiting != "upstream:uncertain" {
		t.Fatalf("unknown upstream cancellation reported as finished: state=%s checkpoint=%+v", current.State, saved)
	}
	if backend.submits != 0 || backend.reconciles != 1 || backend.cancels != 0 {
		t.Fatalf("unexpected upstream operations: %+v", backend)
	}
}
