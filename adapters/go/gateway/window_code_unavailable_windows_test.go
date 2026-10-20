//go:build oa_identitytest && windows

package gateway

import (
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
)

// boundLoopback binds the server end of a real loopback connection from this
// test program.
func boundLoopback(t *testing.T) *loopbackBound {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	connectedAt := time.Now()
	client, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	bound, err := BindLoopback(server, connectedAt, account(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bound.Close() })
	return bound.(*loopbackBound)
}

// A loopback binding whose code check could not be performed serves one
// exchange; the next recheck binds the peer again, that check passes, and the
// passed binding is kept as a finished check's binding is.
func TestALoopbackWhoseCodeCheckFailedBindsAgainAtTheNextExchange(t *testing.T) {
	program := thisProgram(t)
	identity.IdentityTestFailCodeCheck(t, program, 1)
	lb := boundLoopback(t)
	first, subject := lb.binding, lb.Subject()
	if !lb.Peer().CodeUnavailable() {
		t.Fatal("the injected failure did not leave the code unavailable")
	}
	if err := lb.Recheck(); err != nil || lb.binding != first {
		t.Fatalf("the first exchange was not served on its binding: %v", err)
	}
	if err := lb.Recheck(); err != nil {
		t.Fatalf("the second exchange was refused: %v", err)
	}
	second := lb.binding
	if second == first || lb.Peer().CodeUnavailable() || lb.Subject() != subject {
		t.Fatalf("the second exchange did not read the code again: replaced=%v unavailable=%v", second != first, lb.Peer().CodeUnavailable())
	}
	for i := 0; i < 3; i++ {
		if err := lb.Recheck(); err != nil || lb.binding != second {
			t.Fatalf("a finished check's binding was replaced at recheck %d: %v", i, err)
		}
	}
}

// A peer whose check finished keeps its binding across exchanges.
func TestALoopbackWhoseCodeCheckFinishedKeepsItsBinding(t *testing.T) {
	lb := boundLoopback(t)
	first := lb.binding
	if lb.Peer().CodeUnavailable() {
		t.Fatal("an unfailed check left the code unavailable")
	}
	for i := 0; i < 4; i++ {
		if err := lb.Recheck(); err != nil || lb.binding != first {
			t.Fatalf("recheck %d replaced or refused the binding: %v", i, err)
		}
	}
}

// While the check keeps failing, each exchange is served and the code is read
// at most once per recheck.
func TestALoopbackWhoseCodeCheckKeepsFailingReadsAtMostOncePerExchange(t *testing.T) {
	program := thisProgram(t)
	const failures, rechecks = 1000, 6
	identity.IdentityTestFailCodeCheck(t, program, failures)
	lb := boundLoopback(t)
	subject := lb.Subject()
	for i := 0; i < rechecks; i++ {
		if err := lb.Recheck(); err != nil || lb.Subject() != subject || !lb.Peer().CodeUnavailable() {
			t.Fatalf("recheck %d: %v", i, err)
		}
	}
	checks := failures - identity.IdentityTestCodeCheckFailuresLeft(program)
	if checks < 2 || checks > 1+rechecks {
		t.Fatalf("%d code checks for a bind and %d rechecks", checks, rechecks)
	}
}

// Through the window: a client whose code check failed at bind is served, and
// its next request on the same connection is decided with a code check that
// passed.
func TestTheWindowServesAClientWhoseCodeCheckFailedAndReadsAgain(t *testing.T) {
	program := thisProgram(t)
	f := setup(t, realBinding(t))
	f.grant("oalk-unread", program, true)
	identity.IdentityTestFailCodeCheck(t, program, 1)
	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	for i := 0; i < 2; i++ {
		reused := false
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused }}
		req, err := http.NewRequestWithContext(httptrace.WithClientTrace(t.Context(), trace), http.MethodPost, f.base+"/v1/chat/completions",
			strings.NewReader(`{"model":"`+model+`","messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer oalk-unread")
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d: %d %s", i, resp.StatusCode, body)
		}
		if i == 1 && !reused {
			t.Fatal("the second request opened a new connection")
		}
	}
	f.mu.Lock()
	decided := append([]*identity.Peer(nil), f.decided...)
	f.mu.Unlock()
	if len(decided) == 0 || decided[len(decided)-1].CodeUnavailable() {
		t.Fatalf("the last decision did not carry a code check that passed: %d decisions", len(decided))
	}
	if left := identity.IdentityTestCodeCheckFailuresLeft(program); left != 0 {
		t.Fatalf("the injected failure was never read: %d left", left)
	}
}
