package inference

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	acceptance "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestSingleSendHostedWorkload drives ordinary picture and durable job
// calls through one opted-in provider. The fixture closes each durable job
// with a provider-cancelled reply, keeping the aggregate on loopback. Vendor
// media download and per-request credential policy have separate checks.
func TestSingleSendHostedWorkload(t *testing.T) {
	const pictures, jobs = 8, 4
	const picturePath = "/v1/images/generations"
	const submitPath = "/v1/models/black-forest-labs/flux-schnell/predictions"
	const pollPrefix = "/v1/predictions/"

	type observed struct {
		connection uint64
		method     string
		path       string
		delay      time.Duration
	}
	var connections, predictions atomic.Uint64
	var mu sync.Mutex
	var trace []observed
	var listings atomic.Int64
	type arrival struct {
		id uint64
		at time.Time
	}
	type arrivalKey struct{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			listings.Add(1)
			_, _ = io.WriteString(w, `{"data":[{"id":"gpt-image-1"}]}`)
			return
		}
		seen, _ := r.Context().Value(arrivalKey{}).(arrival)
		mu.Lock()
		trace = append(trace, observed{seen.id, r.Method, r.URL.Path, time.Since(seen.at)})
		mu.Unlock()
		if seen.id == 0 || r.Proto != "HTTP/1.1" || !r.Close {
			t.Errorf("unexpected connection settings for %s %s", r.Method, r.URL.Path)
		}
		key := "fixture-replicate"
		if r.URL.Path == picturePath {
			key = "fixture-openai"
		}
		if !slices.Equal(r.Header.Values("Authorization"), []string{"Bearer " + key}) {
			t.Errorf("missing or unexpected fixture credential for %s %s", r.Method, r.URL.Path)
			http.Error(w, "fixture credential required", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == picturePath:
			_, _ = fmt.Fprintf(w, `{"data":[{"b64_json":%q}]}`, base64.StdEncoding.EncodeToString(pngOne))
		case r.Method == http.MethodPost && r.URL.Path == submitPath:
			handle := fmt.Sprintf("fixture-%d", predictions.Add(1))
			_ = json.NewEncoder(w).Encode(replicatePrediction{ID: handle, Status: "starting"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, pollPrefix):
			handle := strings.TrimPrefix(r.URL.Path, pollPrefix)
			_ = json.NewEncoder(w).Encode(replicatePrediction{ID: handle, Status: "canceled"})
		default:
			t.Errorf("unexpected hosted fixture request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	server.Config.ConnContext = func(ctx context.Context, _ net.Conn) context.Context {
		return context.WithValue(ctx, arrivalKey{}, arrival{connections.Add(1), time.Now()})
	}
	server.Start()
	t.Cleanup(server.Close)

	routes := router.New(
		router.NewHosted("openai", server.URL+"/v1", router.WireOpenAICompatible, "openai"),
		router.NewHosted("replicate", server.URL, router.WireReplicatePredictions, "replicate"),
	)
	headers := func(name string) map[string]string {
		return map[string]string{"Authorization": "Bearer fixture-" + name}
	}
	routes.UseCredentials(func(_ context.Context, _, name, _ string) (map[string]string, error) {
		return headers(name), nil
	})
	if err := routes.SurveyContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	outputs := &imageStore{}
	provider, err := New(Config{Router: routes, SingleSend: true, SurveyAge: time.Hour,
		Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil },
		Apply: func(_ context.Context, subject Subject, consumer, name, target string) (map[string]string, string) {
			if subject != caller || consumer != ImageContract || target != router.Target(server.URL) || (name != "openai" && name != "replicate") {
				t.Errorf("unexpected binding for the hosted workload credential %q", name)
				return nil, "unavailable"
			}
			return headers(name), "applied"
		},
		PrepareContentWrite: outputs.prepare,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	provider.surveyed = time.Now()
	execution := NewJobExecution(provider, func(_ context.Context, scope, credential string) (Subject, ContentOutcome) {
		if scope != "caller-scope" || credential != "replicate" {
			return Subject{}, ContentForbidden
		}
		return caller, ContentResolved
	}, func(err error) { t.Error(err) })
	accepted, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "owner", execution)
	if err != nil {
		t.Fatal(err)
	}
	var submissions []acceptance.RequestIdentity
	for i := 1; i <= jobs; i++ {
		submission := durableSubmission(t, accepted, fmt.Sprintf("fixture-job-%d", i), jobwire.ProfileImageBatch)
		answer, err := accepted.Bind("caller-scope").Submit(submission)
		if err != nil || answer.Receipt == nil {
			t.Fatalf("fixture job %d: %+v, %v", i, answer, err)
		}
		submissions = append(submissions, submission.Identity)
	}
	began := time.Now()
	stopJobs := executeUntilCleanup(t, accepted)
	var pictureOps []string
	for i := 1; i <= pictures; i++ {
		picture := provider.StartImage(t.Context(), caller, imageRequestFixture(wire.ImageModeGenerate, 1))
		if picture.Outcome != wire.StartOutcomeAccepted || picture.Host != "openai" {
			t.Fatalf("fixture picture %d: %+v", i, picture)
		}
		pictureOps = append(pictureOps, picture.Operation)
	}
	for _, operation := range pictureOps {
		_, end := drainImage(t, provider, caller, operation)
		if end.Outcome != wire.ReplyOutcomeCompleted || len(end.Deliveries) != 1 {
			t.Fatalf("fixture picture result: %+v", end)
		}
	}
	for _, submission := range submissions {
		end := waitDurable(t, accepted.BindOperations("caller-scope"), submission, true)
		if end.State != acceptance.WorkStateCancelled {
			t.Fatalf("fixture job result: %+v", end)
		}
	}
	workloadTime := time.Since(began)
	stopping := time.Now()
	stopJobs()
	if err := provider.Close(); err != nil {
		t.Fatal(err)
	}
	shutdownTime := time.Since(stopping)

	delivered := 0
	outputs.mu.Lock()
	for _, data := range outputs.data {
		if len(data) != 0 {
			delivered++
			if !bytes.Equal(data, pngOne) {
				t.Error("fixture produced different image bytes")
			}
		}
	}
	outputs.mu.Unlock()
	if delivered != pictures {
		t.Fatalf("fixture committed %d pictures, want %d", delivered, pictures)
	}

	mu.Lock()
	seen := slices.Clone(trace)
	mu.Unlock()
	want := map[string]int{http.MethodPost + " " + picturePath: pictures, http.MethodPost + " " + submitPath: jobs}
	for i := 1; i <= jobs; i++ {
		want[fmt.Sprintf("GET %sfixture-%d", pollPrefix, i)] = 1
	}
	unique := map[uint64]bool{}
	var maxDelay time.Duration
	for _, request := range seen {
		key := request.method + " " + request.path
		want[key]--
		if unique[request.connection] {
			t.Errorf("fixture requests shared connection %d", request.connection)
		}
		unique[request.connection] = true
		maxDelay = max(maxDelay, request.delay)
	}
	for key, left := range want {
		if left != 0 {
			t.Errorf("fixture request count differs by %d for %s", left, key)
		}
	}
	t.Logf("%d pictures, %d terminal jobs, %d hosted requests on %d connections, %d separate Router listings, workload %s, max accepted-connection to handler delay %s, shutdown %s",
		delivered, len(submissions), len(seen), len(unique), listings.Load(), workloadTime, maxDelay, shutdownTime)
}
