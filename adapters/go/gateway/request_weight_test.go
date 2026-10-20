package gateway

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
)

// fixtureCaller is the caller whose share a fixture binding's requests
// count in.
var fixtureCaller = listen.CallerOf(fixturePeer)

// peakDuring is the most heap in use while run runs, above what was in use
// before it, in MiB.
func peakDuring(run func()) uint64 {
	var base, seen runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&base)
	peak, stop, done := base.HeapInuse, make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			runtime.ReadMemStats(&seen)
			peak = max(peak, seen.HeapInuse)
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	run()
	close(stop)
	<-done
	return (peak - base.HeapInuse) >> 20
}

// A body of tiny values takes far more memory decoded than spelled. The window
// weighs each body before it decodes it, on every route, and a body over the
// caller's whole share is a context overflow.
func TestABodyIsWeighedBeforeItIsDecoded(t *testing.T) {
	f := visionWindow(t, nil, nil)
	tiny := func(field string, n int) string {
		return `{"model":"` + model + `","` + field + `":[` + strings.TrimSuffix(strings.Repeat("{},", n/3), ",") + `]}`
	}
	chats := f.up.chats.Load()
	for _, c := range []struct {
		path, body string
		code       any
	}{
		{"/v1/chat/completions", tiny("messages", 31<<20), "context_length_exceeded"},
		{"/v1/messages", tiny("messages", 31<<20), "context_length_exceeded"},
		{"/api/chat", tiny("messages", 31<<20), nil},
		{"/v1/embeddings", tiny("input", 1<<20-100), "context_length_exceeded"},
	} {
		var code int
		var out map[string]any
		used := peakDuring(func() { code, _, out = postSized(t, f, c.path, strings.NewReader(c.body)) })
		t.Logf("%s: peak %d MiB for %d bytes", c.path, used, len(c.body))
		if used > 192 {
			t.Errorf("%s: peak %d MiB, at most 192", c.path, used)
		}
		problem, _ := out["error"].(map[string]any)
		if code != http.StatusBadRequest || c.code != nil && problem["code"] != c.code {
			t.Errorf("%s: %d %.200v", c.path, code, out)
		}
	}
	// A small body counts by its weight too: with the share taken it is busy.
	release, err := f.window.cfg.Requests.Take(fixtureCaller, 127<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if code, header, out := postSized(t, f, "/v1/chat/completions", strings.NewReader(tiny("messages", 1<<19))); code != http.StatusServiceUnavailable || header.Get("Retry-After") == "" {
		t.Errorf("over the share: %d %.200v", code, out)
	}
	if f.up.chats.Load() != chats {
		t.Error("a refused body reached the model server")
	}
}

// openBody starts a chat whose headers state n body bytes.
func openBody(t *testing.T, f *fixture, n int) net.Conn {
	t.Helper()
	return openBodyAt(t, f, "/v1/chat/completions", n)
}

// openBodyAt is openBody on path.
func openBodyAt(t *testing.T, f *fixture, path string, n int) net.Conn {
	t.Helper()
	c, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", strings.TrimPrefix(f.base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if end, ok := t.Deadline(); ok {
		if err := c.SetDeadline(end); err != nil {
			t.Fatal(err)
		}
	}
	fmt.Fprintf(c, "POST "+path+" HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer oalk-fields\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", n)
	return c
}

// A counted body keeps its caller's share only while it arrives. One that
// stops is answered 408 and its count ends.
func TestASilentBodyGivesItsShareBack(t *testing.T) {
	f := visionWindow(t, nil, nil)
	f.window.bodyPace = 300 * time.Millisecond
	var silent []net.Conn
	for range 4 {
		silent = append(silent, openBody(t, f, 32<<20))
	}
	for _, c := range silent {
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatal(err)
		}
		//unchecked: the status is what the test reads
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusRequestTimeout {
			t.Fatalf("a silent body: %s", resp.Status)
		}
	}
	for {
		release, err := f.window.cfg.Requests.Take(fixtureCaller, 128<<20)
		if err == nil {
			release()
			return
		}
		if t.Context().Err() != nil {
			t.Fatal("a silent body is still counted")
		}
	}
}

// A slow body that keeps arriving is read to its end, however long the whole
// takes, and its answer may take longer than the pace.
func TestASlowSteadyBodyIsRead(t *testing.T) {
	f := visionWindow(t, nil, nil)
	f.window.bodyPace = 2 * time.Second
	body, _ := json.Marshal(map[string]any{"model": model, "messages": []any{map[string]any{"role": "user", "content": strings.Repeat("x", 12<<20)}}})
	c := openBody(t, f, len(body))
	start := time.Now()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for len(body) > 0 {
		n := min(len(body), 1<<18)
		if _, err := c.Write(body[:n]); err != nil {
			t.Fatal(err)
		}
		body = body[n:]
		<-tick.C
	}
	if took := time.Since(start); took < f.window.bodyPace {
		t.Fatalf("the body took %v, within the pace", took)
	}
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if said, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %.200s", resp.Status, said)
	}
}
