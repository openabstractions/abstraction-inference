package gateway

import (
	"fmt"
	"io"
	"net/http"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// streamStall is how long one frame write to the client may take: the
// provider's idle bound for an operation nobody reads, shortened to the time
// left before the caller's own deadline. Zero means neither side declared a
// bound and the write waits on the caller's context alone. A quiet engine is
// not bounded by it.
func streamStall(r *http.Request, admission wire.ChatAdmission) time.Duration {
	stall := time.Duration(admission.IdleMs) * time.Millisecond
	if deadline, ok := r.Context().Deadline(); ok {
		if left := time.Until(deadline); stall <= 0 || left < stall {
			stall = max(left, time.Millisecond)
		}
	}
	return stall
}

// streamWriter writes stream frames to the client. Each write must finish
// within stall; a write that cannot finish fails, logs that the client
// stopped reading, and stays failed, so the stream ends and the caller
// cancels the engine's request.
type streamWriter struct {
	w      *Window
	rw     http.ResponseWriter
	rc     *http.ResponseController
	stall  time.Duration
	id     string
	failed bool
}

func newStreamWriter(w *Window, rw http.ResponseWriter, stall time.Duration, id string) *streamWriter {
	return &streamWriter{w: w, rw: rw, rc: http.NewResponseController(rw), stall: stall, id: id}
}

// frame writes one frame and flushes it to the client.
func (s *streamWriter) frame(text string) bool {
	if s.failed {
		return false
	}
	if s.stall > 0 {
		//unchecked: a writer without write deadlines still writes; the stall bound then rests on the caller's context
		s.rc.SetWriteDeadline(time.Now().Add(s.stall))
	}
	_, err := io.WriteString(s.rw, text)
	if err == nil {
		if err = s.rc.Flush(); err == http.ErrNotSupported {
			err = nil
		}
	}
	if err != nil {
		s.failed = true
		s.w.report(fmt.Errorf("gateway: stream %s: the client stopped reading within %v; ending the stream: %w", s.id, s.stall, err))
		return false
	}
	return true
}

// done clears the write deadline once the stream has ended.
func (s *streamWriter) done() {
	if s.stall > 0 {
		//unchecked: clearing a deadline the writer may not support
		s.rc.SetWriteDeadline(time.Time{})
	}
}
