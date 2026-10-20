package inference_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	identityremote "github.com/openabstractions/abstraction-identity/remote"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
	routerwire "github.com/openabstractions/abstraction-router/go/abstraction/router"
)

// pairedReachFixture is a runtime paired over loopback mutual TLS with "pc",
// whose own router serves remote-model, beside a local server holding only
// local-model. reach answers the runtime's PairedReach.
type pairedReachFixture struct {
	provider *inference.Provider
	starts   *atomic.Int32
	asked    *atomic.Int32
}

func newPairedReachFixture(t *testing.T, reach func(ask bool) inference.PairedConsent) pairedReachFixture {
	t.Helper()
	serverTLS, clientTLS := remoteLiveTLS(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	starts := &atomic.Int32{}
	chat := selectionRemoteChat{starts: starts, observe: completedRemotePage}
	handler := func(_ context.Context, _ identityremote.Peer, frame []byte) ([]byte, error) {
		return wire.ServeEndpoint(frame, "remote-test", "", &routerwire.RouterDispatcher{Handler: selectionRemoteInventory{}}, &wire.ChatDispatcher{Handler: chat})
	}
	serveCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- (identityremote.Server{TLS: serverTLS, Admit: remoteTestPin(t, clientTLS), Handler: handler, Timeout: 5 * time.Second, MaxFrame: 8 << 20}).Serve(serveCtx, listener)
	}()
	t.Cleanup(func() {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("remote server: %v", err)
		}
	})
	local := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(local.Close)
	pc, err := router.NewRemote("pc", listener.Addr().String(), clientTLS, "", remoteTestPin(t, serverTLS))
	if err != nil {
		t.Fatal(err)
	}
	pc.Profiles = []string{router.ProfileChat}
	routes := router.New(router.OpenAICompatible("local", local.URL, "/v1", []string{"local-model"}), pc)
	asked := &atomic.Int32{}
	cfg := inference.Config{Router: routes, SurveyAge: time.Hour,
		LocalHTTP: func(context.Context, *router.Host) (*http.Client, error) { return local.Client(), nil },
		Decide: func(context.Context, inference.Subject, string, string) (string, error) { return "permitted", nil },
		Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
			return nil, "applied"
		}}
	if reach != nil {
		cfg.PairedReach = func(_ context.Context, host *router.Host, ask bool) inference.PairedConsent {
			if host.Name != "pc" {
				t.Errorf("paired reach read for %s", host.Name)
			}
			if ask {
				asked.Add(1)
			}
			return reach(ask)
		}
	}
	provider, err := inference.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	return pairedReachFixture{provider: provider, starts: starts, asked: asked}
}

func (f pairedReachFixture) start(guarantees ...wire.RequestGuarantee) wire.AdmissionV2 {
	return f.provider.StartV2(context.Background(), selectionCaller, wire.RequestV2{Target: wire.Target{Model: "remote-model"},
		Content: wire.RequestContent{Messages: []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{{Kind: wire.PartKindText, Text: "hello"}}}},
			Guarantees: append([]wire.RequestGuarantee{}, guarantees...)}})
}

// A request without guarantees runs on a paired runtime the sending
// side consented to; local-only@1 keeps it on this machine.
func TestARequestWithoutGuaranteesRunsOnTheConsentedPairedRuntime(t *testing.T) {
	f := newPairedReachFixture(t, func(bool) inference.PairedConsent { return inference.PairedAllowed })
	got := f.start()
	if got.Outcome != wire.StartOutcomeAccepted || got.Host != "pc" {
		t.Fatalf("empty guarantees: %+v", got)
	}
	if end := (selectionFixture{provider: f.provider}).end(t, got.Operation); end.Outcome != wire.ReplyOutcomeCompleted || f.starts.Load() != 1 {
		t.Fatalf("empty guarantees ended %+v, remote starts %d", end, f.starts.Load())
	}
	if got := f.start(wire.RequestGuaranteeLocalOnly); got.Outcome == wire.StartOutcomeAccepted || f.starts.Load() != 1 {
		t.Fatalf("local-only@1 reached the paired runtime: %+v, remote starts %d", got, f.starts.Load())
	}
	if f.asked.Load() != 0 {
		t.Fatalf("a consented pairing asked %d times", f.asked.Load())
	}
}

// A pairing made before 0.9.1 asks once, at the first request that would go
// there. A refusal leaves that machine serving nothing from here.
func TestAPairingWithoutConsentAsksOnceAtItsFirstRequest(t *testing.T) {
	var answer atomic.Int32
	answer.Store(int32(inference.PairedUnasked))
	f := newPairedReachFixture(t, func(ask bool) inference.PairedConsent {
		if ask {
			answer.Store(int32(inference.PairedRefused))
		}
		return inference.PairedConsent(answer.Load())
	})
	if got := f.start(); got.Outcome == wire.StartOutcomeAccepted || f.starts.Load() != 0 || f.asked.Load() != 1 {
		t.Fatalf("refused pairing: %+v, remote starts %d, asked %d", got, f.starts.Load(), f.asked.Load())
	}
	if got := f.start(); got.Outcome == wire.StartOutcomeAccepted || f.starts.Load() != 0 || f.asked.Load() != 1 {
		t.Fatalf("refused pairing asked again: %+v, asked %d", got, f.asked.Load())
	}
}

// Without a paired-reach owner, a paired runtime needs hosted-allowed@1.
func TestNoPairedReachOwnerKeepsThePairOutOfDefaultRequests(t *testing.T) {
	f := newPairedReachFixture(t, nil)
	if got := f.start(); got.Outcome == wire.StartOutcomeAccepted || f.starts.Load() != 0 {
		t.Fatalf("paired runtime served without consent owner: %+v", got)
	}
}
