package inference

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	job "github.com/openabstractions/abstraction-job/go"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
	"github.com/openabstractions/abstraction-rights/go/service/enforce"
	router "github.com/openabstractions/abstraction-router/go"
)

const resendFixtureModel = "black-forest-labs/flux-schnell"

func resendFixtureRequest(profile jobwire.Profile) jobwire.Request {
	request := jobwire.Request{Profile: profile, Image: jobwire.ImageRequest{
		Model: resendFixtureModel, Mode: jobwire.ModeGenerate, Prompt: "test image", Size: "1024x1024", Count: 1,
		Guarantees: []jobwire.RequestGuarantee{jobwire.RequestGuaranteeHostedAllowed}, Extensions: map[string]string{},
	}}
	if profile == jobwire.ProfileVideo {
		request.DurationMs = 1000
	}
	return request
}

func openResendJobFixture(t *testing.T, routes *router.Router, client *http.Client, decide Decider) *videoRuntime {
	t.Helper()
	if decide == nil {
		decide = func(context.Context, Subject, string, string) (string, error) { return "permitted", nil }
	}
	provider, err := New(Config{Router: routes, HTTP: client,
		Decide: decide,
		Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
			return nil, "unavailable"
		},
		PrepareContentWrite: func(context.Context, Subject, string, string, int64) (ContentCommitter, ContentOutcome) {
			return func(context.Context, string, []byte) ContentOutcome { return ContentResolved }, ContentResolved
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	fixture := &videoRuntime{root: t.TempDir(), execution: NewJobExecution(provider, func(context.Context, string, string) (Subject, ContentOutcome) {
		return caller, ContentResolved
	}, nil)}
	fixture.jobs, err = acceptanceprovider.OpenWithExecutor(fixture.root, "resend-fixture", fixture.execution)
	if err != nil {
		t.Fatal(err)
	}
	return fixture
}

func executeResendFixture(t *testing.T, execution *JobExecution, store job.Store, id string) (*job.Record, inferenceJobCheckpoint) {
	t.Helper()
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
	var checkpoint inferenceJobCheckpoint
	if err := current.DecodeCheckpoint(&checkpoint); err != nil {
		t.Fatal(err)
	}
	return current, checkpoint
}

func TestKeylessHostedJobStartsOnlyOnce(t *testing.T) {
	for _, profile := range []jobwire.Profile{jobwire.ProfileImageBatch, jobwire.ProfileVideo} {
		for _, phase := range []string{"submitting", "submitted"} {
			for _, change := range []string{"replacement", "adapter change", "outage"} {
				t.Run(profile.String()+"/"+phase+"/"+change, func(t *testing.T) {
					var starts, polls int
					client := &http.Client{Transport: imageRoundTrip(func(r *http.Request) (*http.Response, error) {
						switch r.Method + " " + r.URL.Path {
						case "POST /v1/models/" + resendFixtureModel + "/predictions":
							starts++
							if phase == "submitted" {
								return imageResponse(http.StatusOK, `{"id":"fixture-handle","status":"starting","output":[]}`, nil), nil
							}
						case "GET /v1/predictions/fixture-handle":
							polls++
						default:
							t.Errorf("unexpected fixture method and path: %s %s", r.Method, r.URL.Path)
						}
						return nil, errors.New("test: no reply from fixture")
					})}
					host := router.NewHosted("hosted-fixture", "https://original.fixture.invalid", router.WireReplicatePredictions, "")
					routes := router.NewWithHTTPClient(client, host)
					fixture := openResendJobFixture(t, routes, client, nil)
					submission, accepted := fixture.submitJob(t, "resend-fixture", resendFixtureRequest(profile))
					if accepted.Receipt == nil {
						t.Fatalf("initial hosted admission: %+v", accepted)
					}
					id := accepted.Receipt.OperationID
					store, err := job.NewFileStore(fixture.root)
					if err != nil {
						t.Fatal(err)
					}
					execution := fixture.execution
					now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
					execution.clock = func() time.Time { return now }
					_, original := executeResendFixture(t, execution, store, id)
					wantHandle := ""
					if phase == "submitted" {
						wantHandle = "fixture-handle"
					}
					if original.Phase != phase || original.Handle != wantHandle || original.Adapter != "replicate" || original.Binding != inferenceHostBinding(host) || starts != 1 {
						t.Fatalf("initial hosted checkpoint: %+v, starts %d", original, starts)
					}
					checkSameHost := func() {
						t.Helper()
						before := polls
						now = now.Add(time.Second)
						_, current := executeResendFixture(t, execution, store, id)
						waiting, wantPolls := "upstream:uncertain", before
						if phase == "submitted" {
							waiting, wantPolls = "upstream:unavailable", before+1
						}
						if current.Waiting != waiting || current.HostLostMs != 0 || current.Handle != original.Handle || starts != 1 || polls != wantPolls {
							t.Fatalf("same host recovery: %+v, starts %d, polls %d", current, starts, polls)
						}
					}
					checkSameHost()
					want := "host:replaced"
					switch change {
					case "replacement":
						routes.SetHosts(router.NewHosted(host.Name, "https://replacement.fixture.invalid", host.Wire, ""))
					case "adapter change":
						routes.SetHosts(router.NewHosted(host.Name, host.Base, router.WireFalQueue, ""))
					case "outage":
						want = "host:gone"
						routes.SetHosts()
						_, missing := executeResendFixture(t, execution, store, id)
						if missing.Waiting != "host:unavailable" || missing.HostLostMs != now.UnixMilli() {
							t.Fatalf("first outage: %+v", missing)
						}
						routes.SetHosts(host)
						checkSameHost()
						now = now.Add(time.Minute)
						routes.SetHosts()
						_, missing = executeResendFixture(t, execution, store, id)
						if missing.HostLostMs != now.UnixMilli() {
							t.Fatal("returning host did not reset the outage clock")
						}
						now = now.Add(recordedHostWait - time.Millisecond)
						_, missing = executeResendFixture(t, execution, store, id)
						if missing.Waiting != "host:unavailable" || missing.Replanned {
							t.Fatalf("outage ended early: %+v", missing)
						}
						now = now.Add(time.Millisecond)
					}
					before := polls
					record, stopped := executeResendFixture(t, execution, store, id)
					observed, err := fixture.jobs.BindOperations("caller-scope").ObserveWork(submission.Identity)
					if record.State != job.StateFailed || stopped.Failure != want || stopped.Waiting != "" || stopped.Replanned || stopped.Restarted ||
						stopped.Phase != original.Phase || stopped.Adapter != original.Adapter || stopped.Binding != original.Binding || stopped.Handle != original.Handle ||
						starts != 1 || polls != before {
						t.Fatalf("hosted recovery: state %s, %+v, starts %d, polls %d", record.State, stopped, starts, polls)
					}
					if err != nil || observed.Snapshot == nil || observed.Snapshot.State != acceptance.WorkStateFailed || observed.Snapshot.Failure == nil || observed.Snapshot.Failure.Message != want {
						t.Fatalf("observed recovery: %+v, %v", observed.Snapshot, err)
					}
				})
			}
		}
	}
}

func TestClearedInferenceJobCanOnlyChooseLocalNative(t *testing.T) {
	for _, profile := range []jobwire.Profile{jobwire.ProfileImageBatch, jobwire.ProfileVideo} {
		t.Run(profile.String(), func(t *testing.T) {
			endpoint, routeProfile := "", router.ProfileImage
			if profile == jobwire.ProfileVideo {
				endpoint, routeProfile = serveFakeVideoProvider(t, &fakeVideoProvider{}), router.ProfileVideo
			} else {
				endpoint = serveFakeImageProvider(t, &fakeImageProvider{})
			}
			client := &http.Client{Transport: imageRoundTrip(func(*http.Request) (*http.Response, error) {
				t.Error("planning sent an HTTP request")
				return nil, errors.New("test: unexpected HTTP request")
			})}
			fixture := newNativeJobRuntime(t, "native-fixture", endpoint, resendFixtureModel, routeProfile, nil, func(cfg *Config) { cfg.HTTP = client })
			execution := fixture.execution
			routes := execution.provider.cfg.Router
			native := routes.Hosts()[0]
			hosted := router.NewHosted("hosted-fixture", "https://hosted.fixture.invalid", router.WireReplicatePredictions, "")
			request := resendFixtureRequest(profile)
			work := inferenceJobWork{Scope: "caller-scope", Request: request}
			for _, pin := range []inferenceJobCheckpoint{{Replanned: true}, {Restarted: true}, {Replanned: true, Restarted: true}} {
				routes.SetHosts(hosted)
				routes.Survey()
				if _, result, reason := execution.plan(t.Context(), work, pin, ""); result != acceptance.AcceptanceOutcomeInvalid || !strings.HasPrefix(reason, "host:router:") {
					t.Fatalf("resend with only hosted server: %s %q", result, reason)
				}
				routes.SetHosts(hosted, native)
				routes.Survey()
				if plan, result, reason := execution.plan(t.Context(), work, pin, ""); result != acceptance.AcceptanceOutcomeAccepted || plan.host != native || plan.adapter != "native" {
					t.Fatalf("resend with local server: %s %q, adapter %q", result, reason, plan.adapter)
				}
			}
			if len(request.Image.Guarantees) != 1 || request.Image.Guarantees[0] != jobwire.RequestGuaranteeHostedAllowed {
				t.Fatal("resend planning changed the saved request")
			}
			_, accepted := fixture.submitJob(t, "cleared-fixture", request)
			if accepted.Receipt == nil {
				t.Fatalf("initial admission: %+v", accepted)
			}
			id := accepted.Receipt.OperationID
			store, err := job.NewFileStore(fixture.root)
			if err != nil {
				t.Fatal(err)
			}
			held, err := store.Claim(id, "fixture-executor", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Update(id, held.Lease.Epoch, func(record *job.Record) error {
				return record.SetCheckpoint(inferenceJobCheckpoint{Replanned: true})
			}); err != nil {
				t.Fatal(err)
			}
			if err := store.Release(id, held.Lease.Epoch); err != nil {
				t.Fatal(err)
			}
			routes.SetHosts(hosted)
			routes.Survey()
			current, stopped := executeResendFixture(t, execution, store, id)
			if current.State != job.StateFailed || !stopped.Replanned || stopped.Phase != "" || !strings.HasPrefix(stopped.Failure, "host:router:") ||
				!bytes.Equal(held.Spec, current.Spec) {
				t.Fatalf("cleared job reached a new hosted plan: state %s, %+v", current.State, stopped)
			}
		})
	}
}

func TestInferenceJobFiltersResendHostsBeforeRanking(t *testing.T) {
	for _, profile := range []jobwire.Profile{jobwire.ProfileImageBatch, jobwire.ProfileVideo} {
		t.Run(profile.String(), func(t *testing.T) {
			routeProfile := router.ProfileImage
			if profile == jobwire.ProfileVideo {
				routeProfile = router.ProfileVideo
			}
			models := []string{resendFixtureModel}
			newNative := func(name string) *router.Host {
				t.Helper()
				host, err := router.NewNative(name, "unused-fixture-endpoint", listen.ServerExpectation{}, models, []string{routeProfile},
					router.WithSurveyReady(func() bool { return false }))
				if err != nil {
					t.Fatal(err)
				}
				return host
			}
			first, second := newNative("first-native"), newNative("second-native")
			refused, uncertain := newNative("refused-native"), newNative("uncertain-native")
			offline := newNative("offline-native")
			offline.Unavailable = func() string { return "test:offline" }
			nonnative, err := router.NewImageEngine("local-adapter", models)
			if err != nil {
				t.Fatal(err)
			}
			nonnative.Profiles = []string{router.ProfileImage, router.ProfileVideo}
			client := &http.Client{Transport: imageRoundTrip(func(*http.Request) (*http.Response, error) {
				t.Error("routing fixture attempted HTTP")
				return nil, errors.New("test: unexpected HTTP request")
			})}
			decide := func(_ context.Context, _ Subject, action, resource string) (string, error) {
				if action == ActionComplete {
					switch resource {
					case ResourceHost(refused.Name):
						return "denied", nil
					case ResourceHost(uncertain.Name):
						return "", errors.New("test: decision unavailable")
					}
				}
				return "permitted", nil
			}
			routes := router.NewWithHTTPClient(client)
			execution := openResendJobFixture(t, routes, client, decide).execution
			work := inferenceJobWork{Scope: "caller-scope", Request: resendFixtureRequest(profile)}
			type routeCase struct {
				name    string
				hosts   []*router.Host
				pin     inferenceJobCheckpoint
				want    *router.Host
				outcome acceptance.AcceptanceOutcome
				reason  string
			}
			replanned := inferenceJobCheckpoint{Replanned: true}
			restarted := inferenceJobCheckpoint{Restarted: true}
			for _, test := range []routeCase{
				{"adapter first", []*router.Host{nonnative, first, second}, replanned, first, acceptance.AcceptanceOutcomeAccepted, ""},
				{"adapter later", []*router.Host{second, nonnative, first}, restarted, second, acceptance.AcceptanceOutcomeAccepted, ""},
				{"empty allowance", []*router.Host{nonnative}, replanned, nil, acceptance.AcceptanceOutcomeInvalid, "host:router:" + router.Unauthorised},
				{"offline first", []*router.Host{offline, nonnative, second}, restarted, second, acceptance.AcceptanceOutcomeAccepted, ""},
				{"refused first", []*router.Host{nonnative, refused, second}, replanned, nil, acceptance.AcceptanceOutcomeForbidden, "rights:denied"},
				{"unavailable decision", []*router.Host{nonnative, uncertain, second}, restarted, nil, acceptance.AcceptanceOutcomeUnavailable, "rights:unavailable"},
				{"ordinary adapter first", []*router.Host{nonnative, first, second}, inferenceJobCheckpoint{}, nil, acceptance.AcceptanceOutcomeInvalid, "host:unsupported"},
				{"ordinary native first", []*router.Host{second, nonnative, first}, inferenceJobCheckpoint{}, second, acceptance.AcceptanceOutcomeAccepted, ""},
			} {
				t.Run(test.name, func(t *testing.T) {
					routes.SetHosts(test.hosts...)
					if err := routes.SurveyContext(t.Context()); err != nil {
						t.Fatal(err)
					}
					plan, outcome, reason := execution.plan(t.Context(), work, test.pin, "")
					if plan.host != test.want || outcome != test.outcome || reason != test.reason {
						t.Fatalf("plan selected %v, %s %q; expected %v, %s %q", plan.host, outcome, reason, test.want, test.outcome, test.reason)
					}
				})
			}
		})
	}
}

type resendSurveyBackend struct{ *fakeDurableBackend }

func (resendSurveyBackend) Supports(host *router.Host, request jobwire.Request) bool {
	return (nativeImageJobBackend{}).Supports(host, request)
}

func TestInferenceJobRechecksSavedSubjectBeforeResend(t *testing.T) {
	native, err := router.NewNative("native-fixture", "unused-fixture-endpoint", listen.ServerExpectation{},
		[]string{resendFixtureModel}, []string{router.ProfileImage}, router.WithSurveyReady(func() bool { return false }))
	if err != nil {
		t.Fatal(err)
	}
	native.BindingID = "current-fixture-binding"
	routes := router.New(native)
	var standing int
	provider, err := New(Config{Router: routes,
		Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil },
		Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
			t.Error("the native resend tried to apply a provider credential")
			return nil, "unavailable"
		},
		Standing: func(ctx context.Context, saved Subject, host, credential string) (string, error) {
			standing++
			binding, selected := enforce.ExpectedHostBinding(ctx, host)
			if saved != caller || host != native.Name || credential != "" || !selected || binding != native.BindingID {
				t.Error("resend checked the wrong saved subject or selected host")
			}
			return "rights:not_granted", nil
		},
		PrepareContentWrite: func(context.Context, Subject, string, string, int64) (ContentCommitter, ContentOutcome) {
			return func(context.Context, string, []byte) ContentOutcome { return ContentResolved }, ContentResolved
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer provider.Close()
	execution := NewJobExecution(provider, func(context.Context, string, string) (Subject, ContentOutcome) {
		return caller, ContentResolved
	}, nil)
	backend := &fakeDurableBackend{uncertain: true}
	execution.backends[1] = resendSurveyBackend{backend}
	request := resendFixtureRequest(jobwire.ProfileImageBatch)
	prepared, _, err := execution.PrepareScoped("resend-scope", "resend-fixture", InferenceJobKind,
		jobwire.Encode(&jobwire.Document{Request: &request}), []string{RecoverableUpstreamGuarantee})
	if err != nil {
		t.Fatal(err)
	}
	store := job.NewMemoryStore()
	record := job.Record{ID: "resend-fixture", Kind: InferenceJobKind, State: job.StatePending, Spec: prepared}
	prior := inferenceJobCheckpoint{Binding: "prior-fixture-binding", Replanned: true}
	if err := record.SetCheckpoint(prior); err != nil {
		t.Fatal(err)
	}
	id, err := store.Submit(record)
	if err != nil {
		t.Fatal(err)
	}
	current, checkpoint := executeResendFixture(t, execution, store, id)
	if standing != 1 || backend.submits != 0 || backend.reconciles != 0 || current.State != job.StateFailed ||
		checkpoint.Failure != "rights:not_granted" || checkpoint.Binding != prior.Binding || checkpoint.Phase != "" {
		t.Fatalf("refused resend: standing %d, sends %d/%d, state %s, checkpoint %+v",
			standing, backend.submits, backend.reconciles, current.State, checkpoint)
	}
}

func TestInferenceJobResendUsesTheSharedSurvey(t *testing.T) {
	for _, mode := range []struct {
		name  string
		warm  bool
		reads int32
	}{
		{"fresh snapshot", true, 1},
		{"stale snapshot", true, 2},
		{"slow listing", false, 1},
		{"listing credential unavailable", false, 1},
		{"canceled refresh", true, 2},
	} {
		for _, route := range []struct {
			name           string
			native, resend bool
		}{
			{"ordinary native", true, false},
			{"resend native", true, true},
			{"ordinary without native", false, false},
			{"resend without native", false, true},
		} {
			t.Run(mode.name+"/"+route.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					const listingKey, jobKey = "fixture-listing", "fixture-job"
					type jobContextKey struct{}
					ctx := context.WithValue(t.Context(), jobContextKey{}, true)
					hosted := router.NewHosted("hosted-fixture", "https://catalogue.fixture.invalid", router.WireReplicatePredictions, listingKey)
					native, err := router.NewNative("native-fixture", "unused-fixture-endpoint", listen.ServerExpectation{},
						[]string{resendFixtureModel}, []string{router.ProfileImage}, router.WithSurveyReady(func() bool { return false }))
					if err != nil {
						t.Fatal(err)
					}
					hosts := []*router.Host{hosted}
					if route.native {
						hosts = append(hosts, native)
					}
					client := &http.Client{Transport: imageRoundTrip(func(*http.Request) (*http.Response, error) {
						t.Error("survey fixture attempted a work request over HTTP")
						return nil, errors.New("test: unexpected HTTP request")
					})}
					routes := router.NewWithHTTPClient(client, hosts...)
					var listings, rights atomic.Int32
					var listingCanceled atomic.Bool
					releaseListing := make(chan struct{})
					routes.UseCredentials(func(ctx context.Context, consumer, name, target string) (map[string]string, error) {
						if consumer != router.CredentialConsumer || name != listingKey || target != "catalogue.fixture.invalid" || ctx.Value(jobContextKey{}) != nil {
							t.Error("listing used an unexpected credential, target, or caller context")
						}
						read := listings.Add(1)
						switch {
						case mode.name == "slow listing":
							<-releaseListing
						case mode.name == "listing credential unavailable":
							return nil, errors.New("test: catalogue credential unavailable")
						case mode.name == "canceled refresh" && read == 2:
							<-ctx.Done()
							listingCanceled.Store(true)
							return nil, ctx.Err()
						}
						return nil, nil
					})
					provider, err := New(Config{Router: routes, HTTP: client,
						Decide: func(ctx context.Context, subject Subject, action, resource string) (string, error) {
							if ctx.Value(jobContextKey{}) != true || subject != caller || action != ActionComplete || resource != ResourceHost(native.Name) {
								t.Error("job Rights check used an unexpected caller, action, or host")
							}
							rights.Add(1)
							return "permitted", nil
						},
						Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
							t.Error("job tried to apply a provider credential")
							return nil, "unavailable"
						},
						PrepareContentWrite: func(context.Context, Subject, string, string, int64) (ContentCommitter, ContentOutcome) {
							return func(context.Context, string, []byte) ContentOutcome {
								t.Error("job unexpectedly published content")
								return ContentUnavailable
							}, ContentResolved
						},
					})
					if err != nil {
						t.Fatal(err)
					}
					defer provider.Close()
					if mode.warm {
						if err := routes.SurveyContext(t.Context()); err != nil {
							t.Fatal(err)
						}
					}
					if mode.name == "stale snapshot" {
						// The hosted listing's reading passes its Router bound
						// (ROUTE-IDLE); the provider holds no survey clock.
						time.Sleep(router.HostedListingEvery)
					}
					if mode.name == "canceled refresh" {
						_, before := routes.Models(false)
						refresh, cancel := context.WithCancel(t.Context())
						defer cancel()
						done := make(chan error, 1)
						go func() { done <- routes.SurveyContext(refresh) }()
						synctest.Wait()
						cancel()
						if err := <-done; !errors.Is(err, context.Canceled) {
							t.Fatalf("shared refresh: %v", err)
						}
						synctest.Wait()
						_, after := routes.Models(false)
						if !listingCanceled.Load() || !before.Equal(after) || rights.Load() != 0 {
							t.Fatal("canceled refresh changed the snapshot or missed shared cancellation")
						}
					}
					backend := &fakeDurableBackend{uncertain: true}
					execution := NewJobExecution(provider, func(_ context.Context, scope, credential string) (Subject, ContentOutcome) {
						if scope != "caller-scope" || credential != jobKey {
							t.Error("job resolved the wrong scope or credential")
						}
						return caller, ContentResolved
					}, nil)
					execution.backends[1] = resendSurveyBackend{backend}
					request := resendFixtureRequest(jobwire.ProfileImageBatch)
					request.Image.Credential = jobKey
					prepared, _, err := execution.PrepareScoped("caller-scope", "survey-fixture", InferenceJobKind,
						jobwire.Encode(&jobwire.Document{Request: &request}), []string{RecoverableUpstreamGuarantee})
					if err != nil {
						t.Fatal(err)
					}
					store := job.NewMemoryStore()
					record := job.Record{ID: "survey-fixture", Kind: InferenceJobKind, State: job.StatePending, Spec: prepared}
					if err := record.SetCheckpoint(inferenceJobCheckpoint{Replanned: route.resend}); err != nil {
						t.Fatal(err)
					}
					id, err := store.Submit(record)
					if err != nil {
						t.Fatal(err)
					}
					held, err := store.Claim(id, "fixture-executor", time.Minute)
					if err != nil {
						t.Fatal(err)
					}
					done := make(chan error, 1)
					start := time.Now()
					go func() { done <- execution.execute(ctx, store, held) }()
					// A job with no host it may use reads the Router's
					// committed state and starts no listing (ROUTE-IDLE).
					reads := mode.reads
					if !route.native {
						reads = 0
						if mode.warm {
							reads = 1
						}
						if mode.name == "canceled refresh" {
							reads = 2
						}
					}
					if mode.name == "slow listing" && !route.native {
						close(releaseListing)
					}
					if mode.name == "slow listing" && route.native {
						synctest.Wait()
						select {
						case err := <-done:
							done <- err
							t.Error("job finished while the shared listing was held")
						default:
						}
						if listings.Load() != 1 || rights.Load() != 0 || backend.submits != 0 {
							t.Error("shared listing crossed into job Rights or work before it finished")
						}
						close(releaseListing)
					}
					if err := <-done; err != nil {
						t.Fatal(err)
					}
					if mode.name == "slow listing" && !time.Now().Equal(start) {
						t.Error("job waited on another timer after the controlled listing")
					}
					current, err := store.Load(id)
					if err != nil {
						t.Fatal(err)
					}
					var pin inferenceJobCheckpoint
					if err := current.DecodeCheckpoint(&pin); err != nil {
						t.Fatal(err)
					}
					if route.native {
						wantRights := int32(1)
						if route.resend {
							wantRights++
						}
						if backend.submits != 1 || rights.Load() != wantRights || pin.Host != native.Name || pin.Waiting != "upstream:uncertain" {
							t.Fatalf("native work: submits %d, Rights %d, checkpoint %+v", backend.submits, rights.Load(), pin)
						}
					} else if backend.submits != 0 || rights.Load() != 0 || pin.Phase != "" || current.State != job.StateFailed {
						t.Fatalf("work without a fitting host: submits %d, Rights %d, state %s, checkpoint %+v", backend.submits, rights.Load(), current.State, pin)
					}
					if listings.Load() != reads || backend.polls+backend.reconciles+backend.cancels != 0 {
						t.Fatalf("listing or work counts: listings %d, polls %d, reconciles %d, cancels %d",
							listings.Load(), backend.polls, backend.reconciles, backend.cancels)
					}
					states, _, _, _, _ := routes.Residency(false)
					for _, state := range states {
						if state.Host == hosted.Name {
							if want := mode.name != "listing credential unavailable"; state.Up != want || (state.Installed == 1) != want {
								t.Errorf("catalogue state: %+v", state)
							}
							return
						}
					}
					t.Error("survey omitted the hosted fixture")
				})
			})
		}
	}
}

func TestNativeVideoJobKeepsBothResendLimits(t *testing.T) {
	for _, firstLoss := range []string{"replaced", "provider lost"} {
		t.Run(firstLoss, func(t *testing.T) {
			lost := []wire.VideoObservation{{Status: wire.VideoStateUnknown}}
			first := &fakeVideoProvider{script: lost, forgetAfter: 1}
			if firstLoss == "replaced" {
				first.loseStart = 1
			}
			fixture := newVideoRuntime(t, serveFakeVideoProvider(t, first), nil)
			_, accepted := fixture.submit(t, "native-resend-fixture", jobwire.ImageRequest{Mode: jobwire.ModeGenerate, Extensions: map[string]string{}})
			if accepted.Receipt == nil {
				t.Fatalf("initial native admission: %+v", accepted)
			}
			id := accepted.Receipt.OperationID
			store, err := job.NewFileStore(fixture.root)
			if err != nil {
				t.Fatal(err)
			}
			execution := fixture.execution
			routes := execution.provider.cfg.Router
			step := func() (*job.Record, inferenceJobCheckpoint) { return executeResendFixture(t, execution, store, id) }
			replace := func(peer *fakeVideoProvider) {
				routes.SetHosts(nativeVideoHost(t, serveFakeVideoProvider(t, peer)))
				routes.Survey()
			}
			assertFlags := func(checkpoint inferenceJobCheckpoint, replanned, restarted bool) {
				t.Helper()
				if checkpoint.Phase != "" || checkpoint.Replanned != replanned || checkpoint.Restarted != restarted {
					t.Fatalf("resend flags for %s first: %+v", firstLoss, checkpoint)
				}
			}
			var hosts []*fakeVideoProvider
			_, initial := step()
			if firstLoss == "replaced" {
				if initial.Phase != "submitting" || initial.Waiting != "upstream:uncertain" {
					t.Fatalf("first native attempt: %+v", initial)
				}
				second := &fakeVideoProvider{script: lost}
				hosts = append(hosts, first, second)
				replace(second)
				_, replanned := step()
				assertFlags(replanned, true, false)
				_, restarted := step()
				assertFlags(restarted, true, true)
			} else {
				assertFlags(initial, false, true)
				first.mu.Lock()
				first.loseStart = 1
				first.mu.Unlock()
				_, restarting := step()
				if restarting.Phase != "submitting" || !restarting.Restarted || restarting.Replanned || restarting.Waiting != "upstream:uncertain" {
					t.Fatalf("second native attempt: %+v", restarting)
				}
				hosts = append(hosts, first)
			}
			last := &fakeVideoProvider{script: lost}
			replace(last)
			if firstLoss == "provider lost" {
				_, replanned := step()
				assertFlags(replanned, true, true)
			}
			record, stopped := step()
			if record.State != job.StateFailed || stopped.Failure != providerLost || !stopped.Replanned || !stopped.Restarted {
				t.Fatalf("third native attempt: state %s, %+v", record.State, stopped)
			}
			starts := 0
			for _, peer := range append(hosts, last) {
				peer.mu.Lock()
				for _, request := range peer.starts {
					if request.RequestID != id {
						t.Error("a resend changed the request id")
					}
					starts++
				}
				peer.mu.Unlock()
			}
			if starts != 3 {
				t.Fatalf("native starts = %d, want initial start and one of each resend", starts)
			}
		})
	}
}
