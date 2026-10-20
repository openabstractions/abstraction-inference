package gateway

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	inference "github.com/openabstractions/abstraction-inference/go"
)

// The window holds its port on 127.0.0.1 and [::1] (ruling 2026-11-24 item
// 43, INF-W15). These tests run the real Listen, binding and routes.

// listenIPv6 listens on [::1]:0, or skips on a machine without IPv6
// loopback.
func listenIPv6(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback is unavailable on this machine: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// minimalConfig is a window configuration whose binder names one fixed
// program.
func minimalConfig() Config {
	return Config{Chat: nopChat{}, Account: "a",
		Keys: func(context.Context, inference.Subject, string) (Grant, string) { return Grant{}, KeyUnknown },
		Bind: func(net.Conn, time.Time) (Bound, error) {
			return fixedBound{subject: inference.Subject{Account: "a", Program: "fixture"}}, nil
		}}
}

// thisProgram is the program the socket-owner binding names for this test
// process.
func thisProgram(t *testing.T) string {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return identity.CanonicalProgramPath(self)
}

// squatterScript listens on [::1]:0 with Python's defaults, prints its pid
// and port, and accepts and holds connections until it is killed.
const squatterScript = `import os, socket
s = socket.socket(socket.AF_INET6)
s.bind(("::1", 0))
s.listen(8)
print(os.getpid(), s.getsockname()[1], flush=True)
held = []
while True:
    held.append(s.accept()[0])
`

// pythonSquatter starts another program of this user that listens on
// [::1] first, and returns its pid, its program and its port.
func pythonSquatter(t *testing.T) (int, string, int) {
	t.Helper()
	listenIPv6(t).Close()
	exe, prefix, program := python(t)
	child := exec.Command(exe, append(prefix, "-c", squatterScript)...)
	child.Stderr = os.Stderr
	out, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { child.Process.Kill(); child.Wait() })
	var pid, port int
	if _, err := fmt.Fscan(bufio.NewReader(out), &pid, &port); err != nil {
		t.Fatalf("the squatter announced nothing: %v", err)
	}
	return pid, program, port
}

// A same-user program that listens on [::1]:<port> first keeps the window
// closed. The error, which GatewayState.why and OllamaState.why carry,
// names the address and that program, never OA's own process, and
// 127.0.0.1:<port> is let go.
func TestASameUserListenerOnIPv6LoopbackKeepsTheWindowClosed(t *testing.T) {
	pid, program, port := pythonSquatter(t)
	address := "127.0.0.1:" + strconv.Itoa(port)
	if l, err := net.Listen("tcp4", address); err != nil {
		t.Skipf("127.0.0.1:%d is taken on this host: %v", port, err)
	} else {
		l.Close()
	}
	w, err := Listen(address, minimalConfig())
	if err == nil {
		w.Close()
		t.Fatalf("the window opened on %s while another program listens on [::1]:%d", address, port)
	}
	t.Logf("refused: %v", err)
	if !strings.Contains(err.Error(), "[::1]:"+strconv.Itoa(port)+" is held by ") {
		t.Fatalf("the refusal does not name the address: %v", err)
	}
	if strings.Contains(err.Error(), "(pid "+strconv.Itoa(os.Getpid())+")") {
		t.Fatalf("the refusal names OA's own process: %v", err)
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "linux" {
		named := "(pid " + strconv.Itoa(pid) + ")"
		if !strings.Contains(err.Error(), named) || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(program)) {
			t.Fatalf("the refusal does not name the squatter %s %s: %v", program, named, err)
		}
	}
	// The window keeps nothing: 127.0.0.1 at the port is free again.
	l, err := net.Listen("tcp4", address)
	if err != nil {
		t.Fatalf("the closed window kept %s: %v", address, err)
	}
	l.Close()
}

// With the window open, a second listener on [::1]:<port> cannot bind.
func TestASecondIPv6ListenerCannotTakeTheOpenWindowsPort(t *testing.T) {
	listenIPv6(t).Close()
	w, err := Listen("127.0.0.1:0", minimalConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(w.listeners) != 2 {
		t.Fatalf("the window holds %d addresses, want 127.0.0.1 and [::1]", len(w.listeners))
	}
	port := w.Addr().(*net.TCPAddr).Port
	if got := w.listeners[1].Addr().String(); got != "[::1]:"+strconv.Itoa(port) {
		t.Fatalf("the second address is %s, want [::1]:%d", got, port)
	}
	second, err := net.Listen("tcp6", "[::1]:"+strconv.Itoa(port))
	if err == nil {
		second.Close()
		t.Fatalf("a second listener bound [::1]:%d while the window holds it", port)
	}
	t.Logf("second [::1] listener: %v", err)
}

// A client of localhost reaches OA over IPv4 and over IPv6. Each connection
// is bound through the socket-owner table to this test process, and the
// Origin and Host guards answer alike on both addresses.
func TestALocalhostClientReachesOAOverBothFamilies(t *testing.T) {
	if !gatewayTransportProvesProgram(t) {
		t.Skip("Program proof unavailable on current loopback transport")
	}
	listenIPv6(t).Close()
	bindReal := realBinding(t)
	var mu sync.Mutex
	boundBy := map[string]string{}
	f := setup(t, func(c net.Conn, at time.Time) (Bound, error) {
		b, err := bindReal(c, at)
		if err == nil {
			family := "tcp4"
			if c.LocalAddr().(*net.TCPAddr).IP.To4() == nil {
				family = "tcp6"
			}
			mu.Lock()
			boundBy[family] = b.Subject().Program
			mu.Unlock()
		}
		return b, err
	})
	port := strconv.Itoa(f.window.Addr().(*net.TCPAddr).Port)
	for _, family := range []struct{ network, address string }{{"tcp4", "127.0.0.1:" + port}, {"tcp6", "[::1]:" + port}} {
		client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, family.network, family.address)
			}}}
		get := func(origin, host string) (int, string) {
			t.Helper()
			req, err := http.NewRequest(http.MethodGet, "http://localhost:"+port+"/api/tags", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Host = host
			if origin != "" {
				req.Header.Set("Origin", origin)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("%s: %v", family.network, err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, string(body)
		}
		if status, body := get("", "localhost:"+port); status != http.StatusOK || !strings.Contains(body, model) {
			t.Fatalf("%s: localhost client got %d %s", family.network, status, body)
		}
		if status, body := get("https://attacker.example", "localhost:"+port); status != http.StatusForbidden {
			t.Fatalf("%s: a web origin got %d %s", family.network, status, body)
		}
		if status, body := get("", "attacker.example:"+port); status != http.StatusForbidden {
			t.Fatalf("%s: a foreign host got %d %s", family.network, status, body)
		}
		client.CloseIdleConnections()
	}
	reasons := map[string]int{}
	for _, r := range f.logged() {
		reasons[r.Reason]++
	}
	if reasons["window:origin"] != 2 || reasons["window:host"] != 2 {
		t.Fatalf("refusal reasons %v, want window:origin and window:host once per family", reasons)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, family := range []string{"tcp4", "tcp6"} {
		if !samePath(boundBy[family], thisProgram(t)) {
			t.Fatalf("over %s the window bound %q, want this test program %s", family, boundBy[family], thisProgram(t))
		}
	}
}

// familyMissing is the error a listen on a machine without IPv6 returns.
func familyMissing() error {
	errno := syscall.EAFNOSUPPORT
	if runtime.GOOS == "windows" {
		errno = syscall.Errno(10047) // WSAEAFNOSUPPORT
	}
	return &net.OpError{Op: "listen", Net: "tcp6", Err: os.NewSyscallError("socket", errno)}
}

// withListen replaces the window's listen for one test.
func withListen(t *testing.T, listen func(network, address string) (net.Listener, error)) {
	t.Helper()
	was := listenOn
	listenOn = listen
	t.Cleanup(func() { listenOn = was })
}

// On a machine that cannot bind IPv6 loopback at all, the window serves
// 127.0.0.1 alone and writes one log line saying so.
func TestWithoutIPv6TheWindowServesIPv4LoopbackAlone(t *testing.T) {
	withListen(t, func(network, address string) (net.Listener, error) {
		if network == "tcp6" {
			return nil, familyMissing()
		}
		return listenExclusive(network, address)
	})
	var lines []string
	cfg := minimalConfig()
	cfg.Log = func(line string) { lines = append(lines, line) }
	w, err := Listen("127.0.0.1:0", cfg)
	if err != nil {
		t.Fatalf("the window did not open without IPv6: %v", err)
	}
	served := make(chan error, 1)
	go func() { served <- w.Serve(context.Background()) }()
	defer func() { w.Close(); <-served }()
	if len(w.listeners) != 1 || w.listeners[0].Addr().String() != w.Addr().String() {
		t.Fatalf("the window holds %v, want 127.0.0.1 alone", w.listeners)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], w.Addr().String()+" serves 127.0.0.1 alone") || !strings.Contains(lines[0], "[::1]") {
		t.Fatalf("log lines %q, want one naming the window and [::1]", lines)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + w.Addr().String() + "/v1/models")
	if err != nil {
		t.Fatalf("the window does not answer on 127.0.0.1: %v", err)
	}
	resp.Body.Close()
}

// Any other failure to bind [::1] keeps the window closed; only a machine
// without IPv6 loopback is served on 127.0.0.1 alone.
func TestAnyOtherIPv6BindFailureKeepsTheWindowClosed(t *testing.T) {
	refused := errors.New("bind refused")
	withListen(t, func(network, address string) (net.Listener, error) {
		if network == "tcp6" {
			return nil, &net.OpError{Op: "listen", Net: "tcp6", Err: refused}
		}
		return listenExclusive(network, address)
	})
	w, err := Listen("127.0.0.1:0", minimalConfig())
	if err == nil {
		w.Close()
		t.Fatal("the window opened on 127.0.0.1 alone after [::1] failed for another reason")
	}
	if !errors.Is(err, refused) || !strings.Contains(err.Error(), "[::1]:") {
		t.Fatalf("refusal %v, want the [::1] address and its cause", err)
	}
}

// A window asked for any port draws another when [::1] is taken at the one
// 127.0.0.1 drew, and holds both addresses at the port it keeps.
func TestAnyPortDrawsAgainWhenIPv6LoopbackIsTaken(t *testing.T) {
	listenIPv6(t).Close()
	var squatted []net.Listener
	t.Cleanup(func() {
		for _, l := range squatted {
			l.Close()
		}
	})
	withListen(t, func(network, address string) (net.Listener, error) {
		if network == "tcp6" && len(squatted) == 0 {
			// Another program takes [::1] at this port first.
			// loopback-scan: judged the address is [::1] at the port the window's 127.0.0.1 listener drew
			l, err := net.Listen("tcp6", address)
			if err != nil {
				t.Fatal(err)
			}
			squatted = append(squatted, l)
		}
		return listenExclusive(network, address)
	})
	w, err := Listen("127.0.0.1:0", minimalConfig())
	if err != nil {
		t.Fatalf("the window did not draw another port: %v", err)
	}
	defer w.Close()
	taken := squatted[0].Addr().(*net.TCPAddr).Port
	port := w.Addr().(*net.TCPAddr).Port
	if port == taken || len(w.listeners) != 2 || w.listeners[1].Addr().(*net.TCPAddr).Port != port {
		t.Fatalf("the window holds %v; [::1]:%d was taken", w.listeners, taken)
	}
}

// A [::1] bind that reads as a missing address family, on a machine where
// [::1] can be bound, keeps the window closed: IPv4 alone is served only
// when IPv6 loopback is absent.
func TestAMissingFamilyErrorWhileIPv6WorksKeepsTheWindowClosed(t *testing.T) {
	listenIPv6(t).Close()
	withListen(t, func(network, address string) (net.Listener, error) {
		if network == "tcp6" && address != "[::1]:0" {
			return nil, familyMissing()
		}
		return listenExclusive(network, address)
	})
	var lines []string
	cfg := minimalConfig()
	cfg.Log = func(line string) { lines = append(lines, line) }
	w, err := Listen("127.0.0.1:0", cfg)
	if err == nil {
		w.Close()
		t.Fatal("the window served 127.0.0.1 alone while [::1] can be bound")
	}
	if len(lines) != 0 {
		t.Fatalf("log lines %q, want none", lines)
	}
}
