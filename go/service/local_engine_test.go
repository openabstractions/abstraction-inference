package service

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	router "github.com/openabstractions/abstraction-router/go"
)

// Native loopback proof normally completes as soon as the local test server
// accepts. Keep a two-second scheduling margin for this one connection.
const fixtureEngineProofLimit = 2 * time.Second

// fixtureLocalEngine connects only to this test's listener, with the binding
// of each dialed socket checked against the process that started the fixture.
func fixtureLocalEngine(t *testing.T, server *httptest.Server) func(context.Context, *router.Host) (*http.Client, error) {
	t.Helper()
	if !identity.LoopbackCeiling().Bindable {
		t.Skip("native loopback proof unavailable")
	}
	expected, err := identity.SelfProcess()
	if err != nil {
		t.Fatal(err)
	}
	address := server.Listener.Addr().String()
	client := &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, target string) (net.Conn, error) {
			if target != address {
				return nil, identity.ErrNotProven
			}
			ctx, cancel := context.WithTimeout(ctx, fixtureEngineProofLimit)
			defer cancel()
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", address)
			if err != nil {
				return nil, err
			}
			if err := verifyFixtureEngine(ctx, conn, expected); err != nil {
				return nil, errors.Join(err, conn.Close())
			}
			return conn, nil
		},
	}}
	return func(ctx context.Context, host *router.Host) (*http.Client, error) {
		if host.Base != server.URL {
			return nil, identity.ErrNotProven
		}
		return client, ctx.Err()
	}
}

func verifyFixtureEngine(ctx context.Context, conn net.Conn, expected identity.Process) error {
	options := &identity.Options{ConnectedAt: time.Now(), SkipCodeSignature: true}
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		binding, err := identity.BindLoopbackServer(conn, options)
		if err == nil {
			defer binding.Close()
			peer, err := binding.Peer()
			if err != nil {
				return err
			}
			process, err := peer.Process.AtLeast(identity.ProofBound)
			if err != nil || process.Recycled || process.PID != expected.PID || !process.StartTime.Equal(expected.StartTime) {
				return errors.Join(identity.ErrNotProven, err)
			}
			return ctx.Err()
		}
		if !errors.Is(err, identity.ErrPeerPending) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}
