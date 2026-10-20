package inference

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

type wakeCalls struct {
	mu       sync.Mutex
	calls    []wakeCall
	active   int
	released int
	err      error
}

type wakeCall struct {
	subject Subject
	why     string
}

func (w *wakeCalls) hold(_ context.Context, subject Subject, why string) (func(), error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return nil, w.err
	}
	w.calls = append(w.calls, wakeCall{subject, why})
	w.active++
	var once sync.Once
	return func() {
		once.Do(func() {
			w.mu.Lock()
			w.active--
			w.released++
			w.mu.Unlock()
		})
	}, nil
}

func (w *wakeCalls) counts() (calls, active, released int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.calls), w.active, w.released
}

func (w *wakeCalls) last() wakeCall {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.calls) == 0 {
		return wakeCall{}
	}
	return w.calls[len(w.calls)-1]
}

func waitForWake(t *testing.T, what string, condition func() bool) {
	t.Helper()
	t.Logf("waiting for %s", what)
	for !condition() {
		time.Sleep(time.Millisecond)
	}
}

func TestRunningModelCallHoldsWakeAndReleasesIt(t *testing.T) {
	t.Run("at the end", func(t *testing.T) {
		wakes := &wakeCalls{}
		f := setup(t, router.WireOpenAICompatible, func(c *Config) { c.Wake = wakes.hold })
		release := make(chan struct{})
		f.up.release = release
		a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
		if a.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("admission %+v", a)
		}
		waitForWake(t, "the wake lease while the call runs", func() bool {
			_, active, _ := wakes.counts()
			return active == 1
		})
		if got := wakes.last(); got.subject != caller || got.why == "" {
			t.Fatalf("wake acquired for %+v %q", got.subject, got.why)
		}
		close(release)
		_, reply, _ := drain(t, f.provider, caller, a.Operation)
		if reply.Outcome != wire.ReplyOutcomeCompleted {
			t.Fatalf("reply %+v", reply)
		}
		waitForWake(t, "the wake release at the end", func() bool {
			calls, active, released := wakes.counts()
			return calls == 1 && active == 0 && released == 1
		})
	})

	t.Run("after a cancel", func(t *testing.T) {
		wakes := &wakeCalls{}
		f := setup(t, router.WireOpenAICompatible, func(c *Config) {
			c.Wake = wakes.hold
			c.Idle = 5 * time.Second
		})
		f.up.hold = true
		f.up.interval = time.Hour
		a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
		if a.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("admission %+v", a)
		}
		waitForWake(t, "the wake lease while the call runs", func() bool {
			_, active, _ := wakes.counts()
			return active == 1
		})
		if cancel := f.provider.Cancel(context.Background(), caller, a.Operation); cancel.Outcome != wire.CancelOutcomeCancelled {
			t.Fatalf("cancel %+v", cancel)
		}
		waitForWake(t, "the wake release after cancel", func() bool {
			_, active, released := wakes.counts()
			return active == 0 && released == 1
		})
	})

	t.Run("after the caller leaves", func(t *testing.T) {
		wakes := &wakeCalls{}
		const idle = 250 * time.Millisecond
		f := setup(t, router.WireOpenAICompatible, func(c *Config) {
			c.Wake = wakes.hold
			c.Idle = idle
		})
		f.up.hold = true
		f.up.interval = time.Hour
		a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
		if a.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("admission %+v", a)
		}
		page := f.provider.Observe(context.Background(), caller, a.Operation, 0, 1, 65536, 5000)
		if len(page.Deltas) != 1 {
			t.Fatalf("first page %+v", page)
		}
		cursor := page.Next
		for page = f.provider.Observe(context.Background(), caller, a.Operation, cursor, 256, 65536, 200); len(page.Deltas) > 0; page = f.provider.Observe(context.Background(), caller, a.Operation, cursor, 256, 65536, 200) {
			cursor = page.Next
		}
		// The caller stops observing mid-wait, as a crashed caller's connection
		// closing would; the idle watchdog then ends the call.
		gone, leave := context.WithCancel(context.Background())
		go func() {
			time.Sleep(30 * time.Millisecond)
			leave()
		}()
		f.provider.Observe(gone, caller, a.Operation, cursor, 256, 65536, 5000)
		waitForWake(t, "the wake release after the caller left", func() bool {
			_, active, released := wakes.counts()
			return active == 0 && released == 1
		})
	})

	t.Run("a refused wake does not fail the call", func(t *testing.T) {
		wakes := &wakeCalls{err: errors.New("not granted")}
		f := setup(t, router.WireOpenAICompatible, func(c *Config) { c.Wake = wakes.hold })
		a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
		if a.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("admission %+v", a)
		}
		_, reply, _ := drain(t, f.provider, caller, a.Operation)
		if reply.Outcome != wire.ReplyOutcomeCompleted {
			t.Fatalf("a refused wake failed the call: %+v", reply)
		}
		if calls, active, released := wakes.counts(); calls != 0 || active != 0 || released != 0 {
			t.Fatalf("wake counts %d %d %d", calls, active, released)
		}
	})
}

func TestAResumeEndsARunningCallRetryable(t *testing.T) {
	t.Run("chat@1", func(t *testing.T) {
		wakes := &wakeCalls{}
		resume := make(chan struct{}, 1)
		f := setup(t, router.WireOpenAICompatible, func(c *Config) {
			c.Wake = wakes.hold
			c.Resume = resume
		})
		f.up.hold = true
		f.up.interval = time.Hour
		a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
		if a.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("admission %+v", a)
		}
		waitForWake(t, "the wake lease while the call runs", func() bool {
			_, active, _ := wakes.counts()
			return active == 1
		})
		resume <- struct{}{}
		_, reply, _ := drain(t, f.provider, caller, a.Operation)
		if reply.Outcome != wire.ReplyOutcomeUnavailable || reply.Reason != "sleep:interrupted" {
			t.Fatalf("a call cut by resume ended %+v", reply)
		}
		waitForWake(t, "the wake release after the slept call", func() bool {
			_, active, released := wakes.counts()
			return active == 0 && released == 1
		})
	})

	t.Run("chat@3", func(t *testing.T) {
		wakes := &wakeCalls{}
		resume := make(chan struct{}, 1)
		f := setup(t, router.WireOpenAICompatible, func(c *Config) {
			c.Wake = wakes.hold
			c.Resume = resume
		})
		f.up.hold = true
		f.up.interval = time.Hour
		client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
		request := chat3HostedRequest(t, client)
		a, err := client.Start(request)
		if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
			t.Fatalf("admission %+v %v", a, err)
		}
		waitForWake(t, "the wake lease while the call runs", func() bool {
			_, active, _ := wakes.counts()
			return active == 1
		})
		resume <- struct{}{}
		for {
			page := f.provider.ObserveV3(t.Context(), caller, a.Request, 0, 256, 65536, 200)
			if page.Outcome != wire.PageOutcomePage {
				t.Fatalf("observe %+v", page)
			}
			for _, event := range page.Events {
				if event.Kind == wire.ChatEventKindEnd && event.End != nil {
					if event.End.Outcome != wire.ChatResultOutcomeFailed || event.End.Cause != "sleep:interrupted" {
						t.Fatalf("a call cut by resume ended %+v", event.End)
					}
					return
				}
			}
		}
	})
}

// The computer and a host on it sleep and continue together, so a resume
// leaves the call running; if the call then fails, sleep is the reason.
func TestAResumeLeavesALocalCallRunning(t *testing.T) {
	cancelled := false
	op := &operation{host: &router.Host{Name: "modelhost"}, cancel: func() { cancelled = true }}
	failed := wire.Reply{Outcome: wire.ReplyOutcomeUnavailable, Reason: "upstream:stream"}
	if got := op.afterSleep(failed); got.Reason != "upstream:stream" {
		t.Fatalf("a call without sleep ended %+v", got)
	}
	if op.interruptSleep() || cancelled || op.stopped() != "" {
		t.Fatal("a resume ended a call on this machine")
	}
	if got := op.afterSleep(failed); got.Reason != SleepInterruptedReason {
		t.Fatalf("a call that failed after sleep ended %+v", got)
	}
	done := wire.Reply{Outcome: wire.ReplyOutcomeCompleted}
	if got := op.afterSleep(done); got.Reason != "" || got.Outcome != wire.ReplyOutcomeCompleted {
		t.Fatalf("a call that completed after sleep ended %+v", got)
	}
}
