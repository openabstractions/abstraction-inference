package gateway

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
)

// busyRetry is the Retry-After of a body the window has no room for now.
const busyRetry = time.Second

// requestHold is one HTTP request's count in the runtime's request table. The
// handler ends it, unless an accepted operation took it over (keep).
type requestHold struct{ release func() }

type requestHoldContext struct{}

func requestHoldOf(r *http.Request) *requestHold {
	held, _ := r.Context().Value(requestHoldContext{}).(*requestHold)
	return held
}

func (h *requestHold) keep() func() {
	release := h.release
	h.release = nil
	if release == nil {
		return func() {}
	}
	return release
}

// bodyPace is how long a counted body may take for each
// listen.DefaultMaxFrame of it, the budget one whole call has to arrive at the
// inference endpoint.
const bodyPace = 35 * time.Second

// uncountedWeight is the weight up to which a body of at most MaxBodyBytes is
// not counted.
const uncountedWeight = 16 << 20

// countedBody reads a request body of at most limit bytes and counts it
// against its caller before it reads past listen.DefaultMaxFrame. A body that
// states no length counts as limit bytes.
type countedBody struct {
	from   io.Reader
	count  func(int64) error
	pace   func()
	stated int64
	limit  int64
	read   int64
	held   bool
	marked int64
}

func (c *countedBody) Read(p []byte) (int, error) {
	if !c.held {
		need := c.stated
		room := int64(listen.DefaultMaxFrame) - c.read
		if need < 0 && room == 0 {
			need = c.limit
		}
		if need > int64(listen.DefaultMaxFrame) {
			if err := c.count(need); err != nil {
				return 0, err
			}
			c.held = true
			c.pace()
		} else {
			p = p[:min(int64(len(p)), max(room, 1))]
		}
	}
	n, err := c.from.Read(p)
	c.read += int64(n)
	if c.held && c.read-c.marked >= int64(listen.DefaultMaxFrame) {
		c.marked = c.read
		c.pace()
	}
	return n, err
}

// paceBody gives the rest of r's body one bodyPace to arrive.
func (w *Window) paceBody(rw http.ResponseWriter) {
	//unchecked: a writer without read deadlines still reads; its body then ends with its connection
	http.NewResponseController(rw).SetReadDeadline(time.Now().Add(w.bodyPace))
}

// readWeighed reads r's body within limit and counts it for b's program: by
// its length while it arrives, and then by its weight, before anything decodes
// it. A counted body that stops arriving ends with os.ErrDeadlineExceeded.
func (w *Window) readWeighed(rw http.ResponseWriter, r *http.Request, b Bound, limit int64) ([]byte, error) {
	if r.ContentLength > limit {
		return nil, &http.MaxBytesError{Limit: limit}
	}
	held := requestHoldOf(r)
	var caller listen.RequestCaller
	if peer := b.Peer(); peer != nil {
		caller = listen.CallerOf(peer)
	}
	// take counts n bytes in place of what the request counted before.
	take := func(n int64) error {
		held.keep()()
		release, err := w.cfg.Requests.Take(caller, n)
		if err == nil {
			held.release = release
		}
		return err
	}
	body := &countedBody{from: http.MaxBytesReader(rw, r.Body, limit), stated: r.ContentLength, limit: limit,
		count: take, pace: func() { w.paceBody(rw) }, held: limit <= MaxBodyBytes}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	//unchecked: a writer without read deadlines has none to clear
	http.NewResponseController(rw).SetReadDeadline(time.Time{})
	if weight := inference.RequestWeight(data); len(data) > MaxBodyBytes || weight > uncountedWeight {
		if err := take(weight); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// refuseSize answers a body the window did not take for its size. A chat over
// limit, or over the caller's whole share by weight, is a context overflow. One
// that does not fit the share now is busy, and one that stopped arriving is
// 408. The rest of the body is read and dropped first, so the client finishes
// writing and reads the answer, which write spells for the route. It reports whether err was about size.
func (w *Window) refuseSize(rw http.ResponseWriter, r *http.Request, limit int64, err error, write func(rw http.ResponseWriter, status int, code, message string)) bool {
	var over *http.MaxBytesError
	var answer refusal
	switch {
	case errors.Is(err, listen.ErrRequestBusy):
		answer = refusal{status: http.StatusServiceUnavailable, code: "busy", retryAfter: busyRetry,
			message: "busy:request_bytes: too many large requests are open; send this one again"}
	case errors.Is(err, os.ErrDeadlineExceeded):
		rw.Header().Set("Connection", "close")
		write(rw, http.StatusRequestTimeout, "timeout", fmt.Sprintf("the request body stopped arriving: under %d MiB came within %v", listen.DefaultMaxFrame>>20, w.bodyPace))
		return true
	case limit > MaxBodyBytes && (errors.As(err, &over) || errors.Is(err, listen.ErrFrameTooLarge)):
		answer = refusal{status: http.StatusBadRequest, code: "context_length_exceeded", message: overflowMessage(0, 0)}
	default:
		return false
	}
	w.paceBody(rw)
	//unchecked: a client that stops writing has left, and the answer below then reaches nobody
	io.CopyN(io.Discard, r.Body, 2*limit)
	if answer.retryAfter > 0 {
		rw.Header().Set("Retry-After", retryAfterHeader(answer.retryAfter))
	}
	write(rw, answer.status, answer.code, answer.message)
	return true
}
