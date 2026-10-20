package inference

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

type chatPermissionCapture struct {
	current func() bool
	stale   atomic.Bool
}

func (c chatRightsCallerContext) ChatPermissionProofGuard() func() bool {
	if c.capture == nil {
		return nil
	}
	return c.capture.current
}

func (c chatRightsCallerContext) NoteStaleChatPermissionProof() {
	if c.capture != nil {
		c.capture.stale.Store(true)
	}
}

type windowChatCaller struct {
	caller chatOperationCaller
	mu     sync.Mutex
	newest atomic.Pointer[windowChatGeneration]
	newer  chan struct{}
	closed bool
}

type windowChatGeneration struct {
	peer *identity.Peer
	pin  *identity.Binding
}

func newWindowChatCaller(caller chatOperationCaller, peer *identity.Peer) (*windowChatCaller, error) {
	if caller.retain == nil {
		return nil, identity.ErrNoBinding
	}
	pin, err := caller.retain(peer)
	if err != nil {
		return nil, err
	}
	if pin == nil {
		return nil, identity.ErrNoBinding
	}
	w := &windowChatCaller{caller: caller, newer: make(chan struct{})}
	w.newest.Store(&windowChatGeneration{peer: peer, pin: pin})
	return w, nil
}

func (w *windowChatCaller) current(peer *identity.Peer) bool {
	generation := w.newest.Load()
	if generation == nil || generation.peer != peer || !w.caller.generationCurrent(peer) {
		return false
	}
	live, err := generation.pin.Alive()
	return live && err == nil
}

func (w *windowChatCaller) observe(ctx context.Context) {
	if !w.caller.matchesObservation(ctx) {
		return
	}
	peer := w.caller.read()
	if peer == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	prior := w.newest.Load()
	if w.closed || prior == nil || peer == prior.peer {
		return
	}
	pin, err := w.caller.retain(peer)
	if err != nil || pin == nil {
		return
	}
	//unchecked: the prior retained pin is superseded and cannot authorize a new edit.
	prior.pin.Close()
	w.newest.Store(&windowChatGeneration{peer: peer, pin: pin})
	close(w.newer)
	w.newer = make(chan struct{})
}

func (w *windowChatCaller) awaitNewer(ctx context.Context, rejected *identity.Peer) bool {
	for {
		w.mu.Lock()
		generation, newer := w.newest.Load(), w.newer
		w.mu.Unlock()
		if generation == nil {
			return false
		}
		if generation.peer != rejected && w.current(generation.peer) {
			return ctx.Err() == nil
		}
		select {
		case <-ctx.Done():
			return false
		case <-w.caller.done:
			return false
		case <-newer:
		}
	}
}

func (w *windowChatCaller) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.closed = true
		generation := w.newest.Swap(nil)
		close(w.newer)
		//unchecked: retirement releases the pin without creating a new caller result.
		generation.pin.Close()
	}
}

func (op *operation) observeWindowChatCaller(ctx context.Context) {
	op.mu.Lock()
	caller := op.chat3.windowCaller
	op.mu.Unlock()
	if caller != nil {
		caller.observe(ctx)
	}
}

func (op *operation) captureChatPermission(peer *identity.Peer) *chatPermissionCapture {
	if native := op.chat3.nativeCaller; native != nil {
		return &chatPermissionCapture{current: func() bool {
			now := time.Now()
			return native.newest.Load().validAt(peer, now)
		}}
	}
	op.mu.Lock()
	window := op.chat3.windowCaller
	op.mu.Unlock()
	if window != nil {
		return &chatPermissionCapture{current: func() bool { return window.current(peer) }}
	}
	return nil
}

func (op *operation) waitAfterStaleChatPermission(ctx context.Context, peer *identity.Peer, changed <-chan struct{}) bool {
	op.chatWaiting(wire.ChatProgressPhaseAuthorizing)
	op.mu.Lock()
	window := op.chat3.windowCaller
	op.mu.Unlock()
	if window != nil {
		if !window.awaitNewer(ctx, peer) {
			if ctx.Err() == nil {
				op.stop("cancel")
			}
			return false
		}
		return true
	}
	return awaitChatCaller(ctx, changed)
}
