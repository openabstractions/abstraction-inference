package inference

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// comfyTestWait is the test's remaining time.
func comfyTestWait(t *testing.T) time.Duration {
	if deadline, ok := t.Deadline(); ok {
		return time.Until(deadline)
	}
	return 10 * time.Minute
}

// comfyStream is a fake ComfyUI /ws: it upgrades the request and writes the
// text messages sent to it as unmasked server frames.
type comfyStream struct {
	mu       sync.Mutex
	messages chan string
	dials    int
	clientID string
}

func newComfyStream() *comfyStream { return &comfyStream{messages: make(chan string, 64)} }

func (c *comfyStream) serve(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.dials++
	c.clientID = r.URL.Query().Get("clientId")
	c.mu.Unlock()
	sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	conn, buffered, err := w.(http.Hijacker).Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + base64.StdEncoding.EncodeToString(sum[:]) + "\r\n\r\n")
	buffered.Flush()
	gone := make(chan struct{})
	go func() { io.Copy(io.Discard, conn); close(gone) }()
	for {
		select {
		case message, ok := <-c.messages:
			if !ok {
				return
			}
			if _, err := conn.Write(serverFrame(0x1, []byte(message))); err != nil {
				return
			}
		case <-gone:
			return
		}
	}
}

func serverFrame(opcode byte, payload []byte) []byte {
	frame := []byte{0x80 | opcode}
	switch n := len(payload); {
	case n < 126:
		frame = append(frame, byte(n))
	default:
		frame = append(frame, 126, byte(n>>8), byte(n))
	}
	return append(frame, payload...)
}

func (c *comfyStream) send(kind, promptID string, node *string) {
	data := map[string]any{"prompt_id": promptID}
	if kind == "executing" {
		data["node"] = node
	}
	raw, _ := json.Marshal(map[string]any{"type": kind, "data": data})
	c.messages <- string(raw)
}

// finish sends the events of a finished run: a status line, a preview
// binary frame's neighbour message, and executing with node null.
func (c *comfyStream) finish(promptID string) {
	node := "7"
	c.send("execution_start", promptID, nil)
	c.send("executing", promptID, &node)
	c.send("progress", promptID, nil)
	c.send("executing", promptID, nil)
}

// withComfyEvents routes /ws to stream and finishes each prompt the inner
// handler accepts, after its answer is written.
func withComfyEvents(stream *comfyStream, inner http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ws" {
			stream.serve(w, r)
			return
		}
		if r.URL.Path != "/prompt" {
			inner(w, r)
			return
		}
		recorder := httptest.NewRecorder()
		inner(recorder, r)
		for key, values := range recorder.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(recorder.Code)
		w.Write(recorder.Body.Bytes())
		var accepted struct {
			PromptID string `json:"prompt_id"`
		}
		if json.Unmarshal(recorder.Body.Bytes(), &accepted) == nil && accepted.PromptID != "" {
			stream.finish(accepted.PromptID)
		}
	}
}

// A ComfyUI run ends within 100 ms of ComfyUI's terminal event, reads
// /history only after it, and the stream carries the prompt's client_id.
func TestComfyRunEndsOnTheExecutedEvent(t *testing.T) {
	stream := newComfyStream()
	var mu sync.Mutex
	var paths []string
	var clientID string
	posted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ws" {
			stream.serve(w, r)
			return
		}
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		switch r.URL.Path {
		case "/prompt":
			var body struct {
				ClientID string `json:"client_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			clientID = body.ClientID
			io.WriteString(w, `{"prompt_id":"p1"}`)
			close(posted)
		case "/history/p1":
			io.WriteString(w, `{"p1":{"status":{"completed":true,"status_str":"success"},"outputs":{"7":{"images":[{"filename":"out.png","subfolder":"","type":"output"}]}}}}`)
		case "/view":
			w.Write(pngOne)
		}
	}))
	defer server.Close()
	done := make(chan imageBackendReply, 1)
	go func() {
		done <- runComfyImage(context.Background(), server.Client(), router.ComfyUI(server.URL), "model.safetensors", wire.ImageRequest{Prompt: "test", Size: "512x512", Count: 1, Extensions: map[string]string{}}, imageTestBounds(), func(int64, string) {})
	}()
	deadline := time.NewTimer(comfyTestWait(t))
	defer deadline.Stop()
	select {
	case <-posted:
	case <-deadline.C:
		t.Fatal("prompt not posted")
	}
	node := "7"
	stream.send("execution_start", "p1", nil)
	stream.send("executing", "p1", &node)
	stream.send("executing", "other", nil)
	select {
	case reply := <-done:
		t.Fatalf("run ended before its terminal event: %+v", reply)
	case <-time.After(50 * time.Millisecond):
	}
	mu.Lock()
	if strings.Join(paths, ",") != "/prompt" {
		t.Fatalf("read before the terminal event: %v", paths)
	}
	mu.Unlock()
	sent := time.Now()
	stream.send("executing", "p1", nil)
	var reply imageBackendReply
	select {
	case reply = <-done:
	case <-deadline.C:
		t.Fatal("run did not end")
	}
	if elapsed := time.Since(sent); elapsed > 100*time.Millisecond {
		t.Fatalf("run ended %v after the executed event", elapsed)
	}
	if reply.outcome != wire.ReplyOutcomeCompleted || len(reply.images) != 1 {
		t.Fatalf("reply %+v", reply)
	}
	stream.mu.Lock()
	defer stream.mu.Unlock()
	if stream.dials != 1 || stream.clientID == "" || stream.clientID != clientID {
		t.Fatalf("stream dials=%d client=%q prompt client=%q", stream.dials, stream.clientID, clientID)
	}
}

// A dropped event stream ends the run with its cause and removes the queued
// prompt; an execution error ends it without reading history.
func TestComfyStreamEndAndExecutionError(t *testing.T) {
	for _, end := range []string{"drop", "error", "interrupted"} {
		t.Run(end, func(t *testing.T) {
			stream := newComfyStream()
			var histories, deletes int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/ws":
					stream.serve(w, r)
				case "/prompt":
					io.WriteString(w, `{"prompt_id":"p1"}`)
					switch end {
					case "drop":
						close(stream.messages)
					case "error":
						stream.send("execution_error", "p1", nil)
					default:
						stream.send("execution_interrupted", "p1", nil)
					}
				case "/history/p1":
					histories++
				case "/queue":
					deletes++
					io.WriteString(w, `{}`)
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), comfyTestWait(t))
			defer cancel()
			reply := runComfyImage(ctx, server.Client(), router.ComfyUI(server.URL), "model.safetensors", wire.ImageRequest{Prompt: "test", Size: "512x512", Count: 1, Extensions: map[string]string{}}, imageTestBounds(), func(int64, string) {})
			want := map[string]string{"drop": "upstream:events", "error": "upstream:status", "interrupted": "upstream:interrupted"}[end]
			wantDeletes := map[string]int{"drop": 1}[end]
			if reply.outcome != wire.ReplyOutcomeUnavailable || reply.reason != want || histories != 0 || deletes != wantDeletes {
				t.Fatalf("reply=%+v histories=%d deletes=%d", reply, histories, deletes)
			}
		})
	}
}

// eofBody is an upgraded response body whose stream ends at once.
type eofBody struct{ io.Reader }

func (eofBody) Write(p []byte) (int, error) { return len(p), nil }
func (eofBody) Close() error                { return nil }

// upgradeResponse answers a round-tripped /ws dial with a valid 101 whose
// stream ends immediately.
func upgradeResponse(r *http.Request) *http.Response {
	sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	header := http.Header{}
	header.Set("Sec-WebSocket-Accept", base64.StdEncoding.EncodeToString(sum[:]))
	return &http.Response{StatusCode: http.StatusSwitchingProtocols, Header: header, Body: eofBody{bytes.NewReader(nil)}}
}
