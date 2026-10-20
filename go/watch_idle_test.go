package inference

import (
	"sync/atomic"
	"testing"
	"time"

	router "github.com/openabstractions/abstraction-router/go"
)

// formerWatchTicks spans five ticks of the 100 ms watch this replaced; an
// idle provider reads its clock in none of them.
const formerWatchTicks = 500 * time.Millisecond

// watchSettle bounds the first pass when the run sets no deadline; the pass
// runs at start, far inside it under parallel load.
const watchSettle = time.Minute

// watchPoll is how often the test reads the clock count while the first
// watch pass settles.
const watchPoll = 10 * time.Millisecond

// With no operation held, the provider's watch sleeps: after its first pass
// it reads no clock and runs no standing check until an operation arrives.
func TestIdleProviderWatchSleeps(t *testing.T) {
	var reads atomic.Int64
	setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		cfg.Now = func() time.Time { reads.Add(1); return time.Now() }
	})
	deadline, ok := t.Deadline()
	if !ok {
		deadline = time.Now().Add(watchSettle)
	}
	for reads.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the watch made no first pass")
		}
		time.Sleep(watchPoll)
	}
	settled := reads.Load()
	time.Sleep(formerWatchTicks)
	if got := reads.Load(); got != settled {
		t.Fatalf("an idle provider read its clock %d times", got-settled)
	}
}
