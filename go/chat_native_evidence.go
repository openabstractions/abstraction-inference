package inference

import (
	"sync"
	"sync/atomic"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
)

// Native evidence belongs to the newest authenticated message about this
// operation. A retained process only supplies liveness for that capture.
type nativeChatEvidence struct {
	peer            *identity.Peer
	boundAt, expiry time.Time
	pin             nativeChatPin
	session         <-chan struct{}
}

type nativeChatPin interface {
	Alive() (bool, error)
	Check(identity.Need) error
	Close() error
}

// nativeChatGeneration holds the same capture deadline and session as the
// retained evidence. Permission edits may sample it without borrowing a pin.
type nativeChatGeneration struct {
	peer    *identity.Peer
	expires time.Time
	pin     nativeChatPin
	session <-chan struct{}
}

func (g *nativeChatGeneration) validAt(peer *identity.Peer, now time.Time) bool {
	if peer == nil || g == nil || g.peer != peer || !g.expires.IsZero() && !now.Before(g.expires) {
		return false
	}
	if g.pin != nil {
		live, err := g.pin.Alive()
		return live && err == nil
	}
	select {
	case <-g.session:
		return false
	default:
		return g.session != nil
	}
}

type nativeChatCaller struct {
	mu       sync.RWMutex
	current  nativeChatEvidence
	newest   atomic.Pointer[nativeChatGeneration]
	subject  Subject
	changed  chan struct{}
	done     chan struct{}
	sessions map[<-chan struct{}]struct{}
	watching sync.WaitGroup
	stop     func()
	closed   bool
	stopping bool
}

type chatOperationFrame interface{ ChatOperationFrame() *listen.FramedCall }

func captureNativeChatEvidence(frame *listen.FramedCall, subject Subject) (nativeChatEvidence, error) {
	if frame == nil {
		return nativeChatEvidence{}, identity.ErrNoBinding
	}
	peer, err := frame.Peer()
	if err != nil {
		return nativeChatEvidence{}, err
	}
	bound, err := identity.SubjectOf(peer, listen.Program)
	if err != nil || bound.Account != subject.Account || bound.Program != subject.Program {
		return nativeChatEvidence{}, identity.ErrNoBinding
	}
	if peer.Platform == "darwin" && peer.Transport == string(identity.TransportUnix) {
		// Only a physical authenticated session survives an exchange.
		done := frame.SessionDone()
		if done == nil || peer.ObservedAt.IsZero() {
			return nativeChatEvidence{}, identity.ErrNoBinding
		}
		select {
		case <-done:
			return nativeChatEvidence{}, identity.ErrPeerGone
		default:
			return nativeChatEvidence{peer: peer, boundAt: peer.ObservedAt, session: done}, nil
		}
	}
	pin, err := frame.RetainProcess()
	if err != nil {
		return nativeChatEvidence{}, err
	}
	return nativeChatEvidence{peer: peer, boundAt: pin.BoundAt(), expiry: pin.EvidenceValidUntil(), pin: pin}, nil
}

func (e nativeChatEvidence) close() {
	if e.pin != nil {
		e.pin.Close()
	}
}

func (e nativeChatEvidence) valid(now func() time.Time) bool {
	if e.peer == nil {
		return false
	}
	if e.pin != nil {
		alive, err := e.pin.Alive()
		if !alive || err != nil || e.pin.Check(listen.Program) != nil {
			return false
		}
		// A retained pin can still describe historical evidence after exit.
		// Check the held occurrence and confirm liveness again before use.
		alive, err = e.pin.Alive()
		return alive && err == nil && (e.expiry.IsZero() || now().Before(e.expiry))
	}
	select {
	case <-e.session:
		return false
	default:
		return e.session != nil && (e.expiry.IsZero() || now().Before(e.expiry))
	}
}

func newNativeChatCaller(e nativeChatEvidence, subject Subject, stop func()) *nativeChatCaller {
	n := &nativeChatCaller{current: e, subject: subject, changed: make(chan struct{}), done: make(chan struct{}), stop: stop}
	n.newest.Store(&nativeChatGeneration{peer: e.peer, expires: e.expiry, pin: e.pin, session: e.session})
	n.addSession(e.session)
	return n
}

// The read lock borrows the exact pin through its liveness check. Renewal and
// Close take the write lock before releasing any handle.
func (n *nativeChatCaller) read(now func() time.Time) (*identity.Peer, <-chan struct{}) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.closed || n.stopping {
		return nil, nil
	}
	if !n.current.valid(now) {
		n.newest.Store(nil)
		return nil, n.changed
	}
	if n.newest.Load() == nil {
		return nil, n.changed
	}
	return n.current.peer, n.changed
}

// commitCurrent joins the final decision to the exact evidence generation.
// commit is the provider's short in-memory dispatch transition.
func (n *nativeChatCaller) commitCurrent(peer *identity.Peer, now func() time.Time, commit func()) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if peer == nil || n.closed || n.stopping || n.newest.Load() == nil || n.current.peer != peer {
		return false
	}
	if !n.current.valid(now) {
		n.newest.Store(nil)
		return false
	}
	commit()
	return true
}

func (n *nativeChatCaller) refresh(frame *listen.FramedCall, now func() time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || n.stopping || frame == nil {
		return
	}
	peer, err := frame.Peer()
	if err != nil {
		return
	}
	if peer == n.current.peer && (n.current.pin != nil || frame.SessionDone() == n.current.session) {
		return // A pooled frame can reuse the same immutable binding.
	}
	fresh, err := captureNativeChatEvidence(frame, n.subject)
	if err != nil {
		return
	}
	n.replaceLocked(fresh, now)
}

func (n *nativeChatCaller) replaceLocked(fresh nativeChatEvidence, now func() time.Time) {
	n.addSession(fresh.session)
	if !fresh.boundAt.After(n.current.boundAt) || !fresh.valid(now) {
		fresh.close()
		return
	}
	n.current.close()
	n.current = fresh
	n.newest.Store(&nativeChatGeneration{peer: fresh.peer, expires: fresh.expiry, pin: fresh.pin, session: fresh.session})
	close(n.changed)
	n.changed = make(chan struct{})
}

// addSession requires the caller lock once the owner is published. Only the
// Darwin Unix message-backed route needs physical session ownership.
func (n *nativeChatCaller) addSession(done <-chan struct{}) {
	if done == nil {
		return
	}
	if _, exists := n.sessions[done]; exists {
		return
	}
	if n.sessions == nil {
		n.sessions = make(map[<-chan struct{}]struct{})
	}
	n.sessions[done] = struct{}{}
	n.watching.Add(1)
	go func() {
		defer n.watching.Done()
		select {
		case <-n.done:
			return
		case <-done:
		}
		n.mu.Lock()
		delete(n.sessions, done)
		n.stopDisconnectedLocked()
		n.mu.Unlock()
	}()
}

func (n *nativeChatCaller) stopDisconnected() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopDisconnectedLocked()
}

func (n *nativeChatCaller) stopDisconnectedLocked() {
	if n.closed || n.stopping || n.current.pin != nil {
		return
	}
	for session := range n.sessions {
		select {
		case <-session:
		default:
			return
		}
	}
	n.stopping = true
	n.newest.Store(nil)
	n.stop()
}

func (n *nativeChatCaller) close() {
	n.mu.Lock()
	if !n.closed {
		n.closed = true
		n.newest.Store(nil)
		close(n.done)
		close(n.changed)
		n.current.close()
		n.current = nativeChatEvidence{}
	}
	n.mu.Unlock()
	n.watching.Wait()
}
