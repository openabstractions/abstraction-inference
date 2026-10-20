package inference

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	jobwire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/job"
	router "github.com/openabstractions/abstraction-router/go"
)

func TestSingleSendConfigOwnsOnlyTheOptedInTransport(t *testing.T) {
	callerTLS := &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
	callerTransport := &http.Transport{TLSClientConfig: callerTLS, ForceAttemptHTTP2: true}
	supplied := &http.Client{Transport: callerTransport, Timeout: time.Minute}
	for _, tc := range []struct {
		name       string
		singleSend bool
		supplied   *http.Client
		invalid    bool
	}{
		{name: "owned", singleSend: true},
		{name: "conflicting", singleSend: true, supplied: supplied, invalid: true},
		{name: "default"},
		{name: "supplied", supplied: supplied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := router.NewHosted("fixture", "http://127.0.0.1:1", router.WireOpenAICompatible, "")
			p, err := New(Config{Router: router.New(host), SingleSend: tc.singleSend, HTTP: tc.supplied,
				Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil },
				Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
					return nil, "applied"
				},
			})
			if tc.invalid {
				if p != nil || err == nil || err.Error() != "inference: HTTP must be nil when SingleSend is enabled" {
					t.Fatalf("conflicting clients returned provider %p, error %v", p, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close() })
			client, reason := p.admittedHTTP(t.Context(), host, false)
			later, laterReason := p.admittedHTTP(t.Context(), host, false)
			if reason != "" || laterReason != "" || client == later || client == p.hostedHTTP || p.hostedSingleSend != tc.singleSend {
				t.Fatalf("hosted client ownership failed, reason %q, later reason %q, single send %t", reason, laterReason, p.hostedSingleSend)
			}
			switch {
			case tc.singleSend:
				if client.Transport != later.Transport {
					t.Fatal("hosted operations did not share the private transport")
				}
				checkPrivateTransport(t, client)
			case tc.supplied == nil:
				if client.Transport != nil || client.Timeout != 0 || client.CheckRedirect != nil || client.Jar != nil {
					t.Fatal("expected the default empty HTTP client")
				}
			default:
				if client.Transport != callerTransport || client.Timeout != supplied.Timeout || callerTransport.TLSClientConfig != callerTLS ||
					!callerTransport.ForceAttemptHTTP2 || callerTransport.TLSNextProto != nil || !slices.Equal(callerTLS.NextProtos, []string{"h2", "http/1.1"}) {
					t.Fatal("caller HTTP and TLS settings changed")
				}
			}
		})
	}
}

func checkPrivateTransport(t *testing.T, client *http.Client) {
	t.Helper()
	if client.Timeout != 0 || client.Jar != nil || client.CheckRedirect != nil {
		t.Fatal("private client HTTP policy")
	}
	wrapper, ok := client.Transport.(*singleSendTransport)
	if !ok || wrapper.inner == nil {
		t.Fatal("private client did not keep its transport inside the wrapper")
	}
	inner := wrapper.inner
	if inner.Proxy == nil || inner.DialContext == nil || inner.MaxIdleConns != 100 || inner.IdleConnTimeout != 90*time.Second ||
		inner.TLSHandshakeTimeout != 10*time.Second || inner.ExpectContinueTimeout != time.Second {
		t.Fatal("private transport defaults")
	}
	if !inner.DisableKeepAlives || inner.Protocols == nil || !inner.Protocols.HTTP1() || inner.Protocols.HTTP2() || inner.Protocols.UnencryptedHTTP2() ||
		inner.ForceAttemptHTTP2 || inner.TLSNextProto == nil || len(inner.TLSNextProto) != 0 {
		t.Fatal("private transport protocol or connection settings")
	}
	if inner.Dial != nil || inner.DialTLS != nil || inner.DialTLSContext != nil || inner.OnProxyConnectResponse != nil ||
		inner.DisableCompression || inner.MaxIdleConnsPerHost != 0 || inner.MaxConnsPerHost != 0 || inner.ResponseHeaderTimeout != 0 ||
		inner.ProxyConnectHeader != nil || inner.GetProxyConnectHeader != nil || inner.MaxResponseHeaderBytes != 0 ||
		inner.WriteBufferSize != 0 || inner.ReadBufferSize != 0 || inner.HTTP2 != nil {
		t.Fatal("unexpected private transport overrides")
	}
	settings := inner.TLSClientConfig
	if settings == nil || !slices.Equal(settings.NextProtos, []string{"http/1.1"}) || settings.RootCAs != nil || settings.InsecureSkipVerify ||
		settings.ServerName != "" || settings.Certificates != nil || settings.ClientSessionCache != nil || settings.GetClientCertificate != nil ||
		settings.VerifyPeerCertificate != nil || settings.VerifyConnection != nil || settings.KeyLogWriter != nil ||
		settings.MinVersion != 0 || settings.MaxVersion != 0 || settings.CipherSuites != nil {
		t.Fatal("private transport TLS settings")
	}
}

func TestSingleSendKeepsDefaultTransportIndependent(t *testing.T) {
	const child = "OA_TEST_SINGLE_SEND_DEFAULT_TRANSPORT"
	if os.Getenv(child) != "1" {
		command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSingleSendKeepsDefaultTransportIndependent$")
		command.Env = append(os.Environ(), child+"=1")
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("isolated HTTP default fixture: %v\n%s", err, output)
		}
		return
	}

	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "loopback service")
	}))
	t.Cleanup(service.Close)
	defaultTransport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = defaultTransport })
	customDefault := func(answer string, settings *tls.Config) *http.Transport {
		transport := &http.Transport{TLSClientConfig: settings, ForceAttemptHTTP2: true}
		transport.RegisterProtocol("http", imageRoundTrip(func(request *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(answer)), Request: request}, nil
		}))
		return transport
	}
	settings := &tls.Config{NextProtos: []string{"fixture"}}
	before := customDefault("earlier default", settings)
	http.DefaultTransport = before
	host := router.NewHosted("fixture", service.URL, router.WireOpenAICompatible, "")
	newProvider := func(singleSend bool) *Provider {
		t.Helper()
		p, err := New(Config{Router: router.New(host), SingleSend: singleSend,
			Decide: func(context.Context, Subject, string, string) (string, error) { return "permitted", nil },
			Apply: func(context.Context, Subject, string, string, string) (map[string]string, string) {
				return nil, "applied"
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	owned := newProvider(true)
	fallback := newProvider(false)
	if before.TLSNextProto != nil || !slices.Equal(settings.NextProtos, []string{"fixture"}) {
		t.Fatal("constructing an inference client changed the caller's default transport")
	}
	read := func(provider *Provider, want string) {
		t.Helper()
		client, reason := provider.admittedHTTP(t.Context(), host, false)
		if reason != "" {
			t.Fatalf("fixture client: %s", reason)
		}
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, service.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil || string(body) != want {
			t.Fatalf("fixture response %q, want %q: %v", body, want, err)
		}
	}
	read(owned, "loopback service")
	read(fallback, "earlier default")
	settings.NextProtos = []string{"fixture-updated"}
	http.DefaultTransport = customDefault("new default", settings)
	read(owned, "loopback service")
	read(fallback, "new default")
}

func TestSingleSendLiveDialerGetsAnIndependentClient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/models":
			_, _ = io.WriteString(w, `{"data":[{"id":"gpt-realtime"}]}`)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/models/fixture/image/predictions":
			if r.Header.Get("Authorization") != "Bearer fixture-job" {
				t.Error("fixture job did not receive its own header")
			}
			_, _ = io.WriteString(w, `{"id":"fixture-prediction","status":"starting"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	var dialAttempts atomic.Int64
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		cfg.SingleSend = true
		live := router.NewHosted("live", server.URL, router.WireOpenAIRealtime, "")
		cfg.Router.SetHosts(append(cfg.Router.Hosts(), live)...)
		if err := cfg.Router.SurveyContext(t.Context()); err != nil {
			t.Fatal(err)
		}
		cfg.PrepareContentWrite = func(context.Context, Subject, string, string, int64) (ContentCommitter, ContentOutcome) {
			return func(context.Context, string, []byte) ContentOutcome { return ContentResolved }, ContentResolved
		}
		cfg.LiveDialer = func(_ context.Context, client *http.Client, _, _, _ string, _ wire.LiveFormat, headers map[string]string) (LiveConnection, error) {
			if _, ok := client.Transport.(*http.Transport); ok {
				t.Error("the dialer received the configurable transport")
			}
			if _, ok := client.Transport.(*singleSendTransport); !ok || client.Timeout != 0 || client.Jar != nil || client.CheckRedirect != nil || len(headers) != 0 {
				t.Error("the live request received changed client settings or headers")
			}
			client.Transport = imageRoundTrip(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("fixture dialer transport")
			})
			client.Timeout = time.Minute
			client.Jar = jar
			client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			dialAttempts.Add(1)
			return nil, NewLiveError(LiveErrorUnavailable)
		}
	})
	f.policy.rules[caller.Program+" "+ActionComplete+" host:live"] = "permitted"

	checkLive := func() {
		t.Helper()
		request := liveRequest()
		request.Credential = ""
		admission := f.provider.StartLive(t.Context(), caller, request)
		if admission.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("live admission: %+v", admission)
		}
		end, _ := liveEnd(t, f.provider, admission.Operation)
		if end.Outcome != wire.ReplyOutcomeUnavailable {
			t.Fatalf("fixture dialer result: %+v", end)
		}
	}
	checkLive()

	chat := f.provider.Start(t.Context(), caller, hostedRequest("openrouter"))
	if chat.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("chat admission: %+v", chat)
	}
	text, result, _ := drain(t, f.provider, caller, chat.Operation)
	if result.Outcome != wire.ReplyOutcomeCompleted || text != "Hello!" {
		t.Fatalf("chat after live dialer: %q, %+v", text, result)
	}

	jobHost := router.NewHosted("replicate", server.URL, router.WireReplicatePredictions, "replicate")
	jobRequest := jobwire.Request{Profile: jobwire.ProfileImageBatch,
		Image: jobwire.ImageRequest{Mode: jobwire.ModeGenerate, Prompt: "test", Size: "1024x1024", Count: 1}}
	execution := NewJobExecution(f.provider, nil, nil)
	backend, _ := execution.backendFor(jobHost, jobRequest)
	replicate, ok := backend.(replicateJobBackend)
	if !ok || replicate.client == f.provider.hostedHTTP || replicate.client.Transport != f.provider.hostedHTTP.Transport {
		t.Fatal("the job did not receive a separate client for the private transport")
	}
	jobResult, err := replicate.Submit(t.Context(), durableJobSubmission{host: jobHost, model: "fixture/image", request: jobRequest,
		headers: map[string]string{"Authorization": "Bearer fixture-job"}})
	if err != nil || jobResult.Handle != "fixture-prediction" || jobResult.State != durableJobRunning {
		t.Fatalf("job after live dialer: %+v, %v", jobResult, err)
	}
	checkLive()
	if dialAttempts.Load() != 2 {
		t.Fatalf("fixture live dial attempts: %d", dialAttempts.Load())
	}
}
