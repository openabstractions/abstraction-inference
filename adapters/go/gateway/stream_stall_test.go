package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// stallEngine admits a request with an idle bound and answers each Observe
// with one text part while it has parts left. It then stays quiet for quiet
// and ends the request completed; a zero quiet holds every later Observe for
// its whole wait with nothing new.
type stallEngine struct {
	nopChat
	idle      time.Duration
	parts     int
	served    int
	quiet     time.Duration
	resumes   time.Time
	cancelled atomic.Bool
}

func (e *stallEngine) StartV3(context.Context, inference.Subject, wire.RequestV3) wire.ChatAdmission {
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: "r1", Model: "m", IdleMs: e.idle.Milliseconds()}
}

func (e *stallEngine) ObserveV3(ctx context.Context, _ inference.Subject, _ string, cursor, _, _, waitMS int64) wire.ChatPage {
	if e.served < e.parts {
		e.served++
		part := &wire.ChatPart{Kind: wire.ChatPartKindText, Text: "tok"}
		return wire.ChatPage{Outcome: wire.PageOutcomePage, Next: cursor + 1, Events: []wire.ChatEvent{{Sequence: cursor, Kind: wire.ChatEventKindPart, Part: part}}}
	}
	wait := time.Duration(waitMS) * time.Millisecond
	if e.quiet > 0 {
		if e.resumes.IsZero() {
			e.resumes = time.Now().Add(e.quiet)
		}
		if !time.Now().Before(e.resumes) {
			stop := wire.FinishReasonStop
			end := wire.ChatResult{Outcome: wire.ChatResultOutcomeCompleted, FinishReason: &stop}
			return wire.ChatPage{Outcome: wire.PageOutcomePage, AtEnd: true, Next: cursor + 1, Events: []wire.ChatEvent{{Sequence: cursor, Kind: wire.ChatEventKindEnd, End: &end}}}
		}
		wait = min(wait, time.Until(e.resumes))
	}
	select {
	case <-ctx.Done():
	case <-time.After(wait):
	}
	return wire.ChatPage{Outcome: wire.PageOutcomePage, Next: cursor}
}

func (e *stallEngine) CancelV3(context.Context, inference.Subject, string) wire.ChatCancellation {
	e.cancelled.Store(true)
	return wire.ChatCancellation{Outcome: wire.CancelOutcomeUnknown}
}

// stuckClient accepts frames until full, then holds each write until its
// write deadline passes, as a client that stopped reading does.
type stuckClient struct {
	*httptest.ResponseRecorder
	room     int
	deadline time.Time
	stuckAt  time.Time
}

func (c *stuckClient) SetWriteDeadline(t time.Time) error { c.deadline = t; return nil }

func (c *stuckClient) Write(p []byte) (int, error) {
	if c.room > 0 {
		c.room--
		return c.ResponseRecorder.Write(p)
	}
	if c.stuckAt.IsZero() {
		c.stuckAt = time.Now()
	}
	time.Sleep(time.Until(c.deadline))
	return 0, os.ErrDeadlineExceeded
}

func (c *stuckClient) WriteString(s string) (int, error) { return c.Write([]byte(s)) }

func streamRequest(path, body string) *http.Request {
	return httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
}

// An engine that goes quiet mid-answer for longer than the idle bound, as one
// holding a whole tool call does, keeps its stream on both wires: the client
// reads the completed end and the engine's request is never cancelled.
func TestAQuietEngineKeepsTheStream(t *testing.T) {
	for _, wireCase := range []struct{ path, body, end string }{
		{"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`, "data: [DONE]"},
		{"/v1/messages", `{"model":"m","max_tokens":8,"messages":[{"role":"user","content":"hi"}],"stream":true}`, "event: message_stop"},
	} {
		synctest.Test(t, func(t *testing.T) {
			engine := &stallEngine{idle: 2 * time.Second, parts: 2, quiet: 3 * 2 * time.Second}
			var logged []string
			w := &Window{cfg: Config{Chat: engine, OnError: func(err error) { logged = append(logged, err.Error()) }}}
			rec := httptest.NewRecorder()
			start := time.Now()
			if strings.HasPrefix(wireCase.path, "/v1/messages") {
				w.anthropicMessages(rec, streamRequest(wireCase.path, wireCase.body), fixedBound{inference.Subject{Account: "a", Program: "/apps/p"}}, Grant{})
			} else {
				w.openAIChat(rec, streamRequest(wireCase.path, wireCase.body), fixedBound{inference.Subject{Account: "a", Program: "/apps/p"}}, Grant{})
			}
			took, body := time.Since(start), rec.Body.String()
			if took < engine.quiet || engine.cancelled.Load() || strings.Contains(body, "stalled") || !strings.Contains(body, wireCase.end) {
				t.Fatalf("%s: ended after %v (quiet %v), cancelled %v, body %q, log %q", wireCase.path, took, engine.quiet, engine.cancelled.Load(), body, logged)
			}
		})
	}
}

// A client that stops reading ends the stream within the bound: the write
// fails at its deadline, the log names the client and the engine's request
// is cancelled.
func TestAStreamEndsWhenTheClientStopsReading(t *testing.T) {
	for _, wireCase := range []struct{ path, body string }{
		{"/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`},
		{"/v1/messages", `{"model":"m","max_tokens":8,"messages":[{"role":"user","content":"hi"}],"stream":true}`},
	} {
		synctest.Test(t, func(t *testing.T) {
			engine := &stallEngine{idle: 2 * time.Second, parts: 1 << 20}
			var logged []string
			w := &Window{cfg: Config{Chat: engine, OnError: func(err error) { logged = append(logged, err.Error()) }}}
			client := &stuckClient{ResponseRecorder: httptest.NewRecorder(), room: 3}
			if strings.HasPrefix(wireCase.path, "/v1/messages") {
				w.anthropicMessages(client, streamRequest(wireCase.path, wireCase.body), fixedBound{inference.Subject{Account: "a", Program: "/apps/p"}}, Grant{})
			} else {
				w.openAIChat(client, streamRequest(wireCase.path, wireCase.body), fixedBound{inference.Subject{Account: "a", Program: "/apps/p"}}, Grant{})
			}
			if client.stuckAt.IsZero() || time.Since(client.stuckAt) > engine.idle || !engine.cancelled.Load() {
				t.Fatalf("%s: stuck at %v, ended %v later (bound %v), cancelled %v", wireCase.path, client.stuckAt, time.Since(client.stuckAt), engine.idle, engine.cancelled.Load())
			}
			if len(logged) == 0 || !strings.Contains(logged[len(logged)-1], "the client stopped reading") {
				t.Fatalf("%s: log %q does not name the client", wireCase.path, logged)
			}
		})
	}
}

// An Ollama stream keeps a quiet engine past the idle bound and ends within
// the bound when its client stops reading, which cancels the engine's request.
func TestAnOllamaStreamKeepsAQuietEngineAndEndsAStuckClient(t *testing.T) {
	const body = `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`
	subject := fixedBound{inference.Subject{Account: "a", Program: "/apps/p"}}
	synctest.Test(t, func(t *testing.T) {
		engine := &stallEngine{idle: 2 * time.Second, parts: 2, quiet: 3 * 2 * time.Second}
		w := &Window{cfg: Config{Chat: engine}}
		rec := httptest.NewRecorder()
		start := time.Now()
		w.ollamaChat(rec, streamRequest("/api/chat", body), subject, Grant{})
		if time.Since(start) < engine.quiet || engine.cancelled.Load() || strings.Contains(rec.Body.String(), "stalled") || !strings.Contains(rec.Body.String(), `"done":true`) {
			t.Fatalf("quiet engine: after %v, cancelled %v, body %q", time.Since(start), engine.cancelled.Load(), rec.Body.String())
		}
	})
	synctest.Test(t, func(t *testing.T) {
		engine := &stallEngine{idle: 2 * time.Second, parts: 1 << 20}
		var logged []string
		w := &Window{cfg: Config{Chat: engine, OnError: func(err error) { logged = append(logged, err.Error()) }}}
		client := &stuckClient{ResponseRecorder: httptest.NewRecorder(), room: 3}
		w.ollamaChat(client, streamRequest("/api/chat", body), subject, Grant{})
		if client.stuckAt.IsZero() || time.Since(client.stuckAt) > engine.idle || !engine.cancelled.Load() ||
			len(logged) == 0 || !strings.Contains(logged[len(logged)-1], "the client stopped reading") {
			t.Fatalf("client stall: stuck at %v, cancelled %v, log %q", client.stuckAt, engine.cancelled.Load(), logged)
		}
	})
}
