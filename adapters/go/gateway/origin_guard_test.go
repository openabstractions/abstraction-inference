package gateway

import (
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	inference "github.com/openabstractions/abstraction-inference/go"
)

// Every /v1 route keeps ruling F's guards (INF-W4): a request carrying an
// Origin, which a browser page's request does, and one addressed to a name
// other than a loopback one, which a page on a DNS-rebound name is, are
// refused 403 before the body is read, even with a key the window would
// accept. The model server sees nothing. A client that sends no Origin to
// 127.0.0.1, localhost or [::1] is answered.
func TestEveryV1RouteRefusesAnOriginAndAForeignHost(t *testing.T) {
	subject := inference.Subject{Account: account(t), Program: "/apps/sdk-client"}
	f := setup(t, func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil })
	f.grant("oalk-guard", subject.Program, true)
	address := f.window.Addr().String()
	_, port, _ := net.SplitHostPort(address)
	routes := []struct{ method, path string }{
		{"POST", "/v1/chat/completions"},
		{"POST", "/v1/messages"},
		{"GET", "/v1/models"},
		{"POST", "/v1/embeddings"},
		{"POST", "/v1/images/generations"},
		{"GET", "/v1/realtime?model=" + model},
		{"POST", "/v1/no-such-route"},
	}
	cases := []struct {
		name, host, origin, reason string
	}{
		{"web page origin", "127.0.0.1:" + port, "https://attacker.example", "window:origin"},
		{"opaque origin", "127.0.0.1:" + port, "null", "window:origin"},
		{"extension origin", "127.0.0.1:" + port, "chrome-extension://abcdefghijklmnopabcdefghijklmnop", "window:origin"},
		{"rebound name", "attacker.example:" + port, "", "window:host"},
		{"name resolving to loopback", "127.0.0.1.nip.io:" + port, "", "window:host"},
		{"missing host", "", "", "window:host"},
	}
	refusals := 0
	for _, route := range routes {
		for _, c := range cases {
			// net/http itself refuses an HTTP/1.1 request without a Host;
			// an HTTP/1.0 one reaches the window.
			version := "1.1"
			if c.host == "" {
				version = "1.0"
			}
			head := fmt.Sprintf("%s %s HTTP/%s\r\n", route.method, route.path, version)
			if c.host != "" {
				head += "Host: " + c.host + "\r\n"
			}
			if c.origin != "" {
				head += "Origin: " + c.origin + "\r\n"
			}
			if route.path == "/v1/realtime?model="+model {
				head += "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
			}
			head += "Authorization: Bearer oalk-guard\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\r\n"
			status, body := rawRequest(t, address, head)
			if status != http.StatusForbidden || !strings.Contains(body, `"permission_error"`) {
				t.Errorf("%s %s, %s: %d %s", route.method, route.path, c.name, status, body)
			}
			refusals++
		}
	}
	records := f.waitLogged(t, refusals)
	for _, r := range records {
		if r.Reason != "window:origin" && r.Reason != "window:host" || r.Program != subject.Program || r.Route != inference.RouteWindow {
			t.Fatalf("audit record: route %s program %s reason %s", r.Route, r.Program, r.Reason)
		}
	}
	if f.up.chats.Load() != 0 {
		t.Fatalf("a refused request reached the model server %d times", f.up.chats.Load())
	}
	chat := `{"model":"` + model + `","messages":[{"role":"user","content":"hi"}],"stream":false}`
	for _, host := range []string{"127.0.0.1:" + port, "localhost:" + port, "[::1]:" + port, "LOCALHOST"} {
		code, body := ollamaPost(t, f, "/v1/chat/completions", chat, map[string]string{"Host": host, "Authorization": "Bearer oalk-guard"})
		if code != http.StatusOK || !strings.Contains(body, "Hello from the window") {
			t.Fatalf("an SDK request addressed to %s: %d %s", host, code, body)
		}
	}
}

// A keyless Ollama caller the window cannot name is refused at accept,
// before its request is read (ruling 2026-11-24 item 39): the keyless route
// binds its caller as every other route does.
func TestAnUnnameableOllamaCallerIsRefusedBeforeItsRequest(t *testing.T) {
	f := setup(t, func(net.Conn, time.Time) (Bound, error) {
		return nil, fmt.Errorf("%w: fixture binder", identity.ErrNotProven)
	})
	head := "POST /api/chat HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\r\n"
	status, body := rawRequest(t, f.window.Addr().String(), head)
	if status != http.StatusForbidden || !strings.Contains(body, "not_proven") {
		t.Fatalf("unnameable Ollama caller: %d %s", status, body)
	}
	records := f.waitLogged(t, 1)
	if len(records) != 1 || records[0].Reason != "binding:not_proven" || records[0].Program != "" || f.up.chats.Load() != 0 {
		t.Fatalf("audit %+v, upstream chats %d", records, f.up.chats.Load())
	}
}
