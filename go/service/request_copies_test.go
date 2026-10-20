package service

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"runtime/pprof"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// measureCopiesDir names the folder TestRequestCopiesMeasured writes its heap
// profiles to. Unset, the measurement does not run.
const measureCopiesDir = "OA_MEASURE_COPIES"

// heapPeak samples HeapInuse until stopped and returns the most it saw.
func heapPeak() (stop func() uint64) {
	var peak atomic.Uint64
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		var seen runtime.MemStats
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			runtime.ReadMemStats(&seen)
			if seen.HeapInuse > peak.Load() {
				peak.Store(seen.HeapInuse)
			}
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}()
	return func() uint64 { close(done); <-stopped; return peak.Load() }
}

// heldPeak measures, until stopped, the most heap the process holds: the
// live heap each collection finds, with collections made frequent while it
// runs, so that garbage a busy machine has not collected yet is not counted.
// It also returns the most heap in use, garbage included, and the live heap
// before it started.
func heldPeak() (stop func() (held, inUse, base uint64)) {
	runtime.GC()
	samples := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples)
	base := samples[0].Value.Uint64()
	old := debug.SetGCPercent(10)
	var held, inUse atomic.Uint64
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			metrics.Read(samples)
			held.Store(max(held.Load(), samples[0].Value.Uint64()))
			inUse.Store(max(inUse.Load(), samples[1].Value.Uint64()))
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}()
	return func() (uint64, uint64, uint64) {
		close(done)
		<-stopped
		debug.SetGCPercent(old)
		return held.Load(), inUse.Load(), base
	}
}

func writeHeapProfile(t *testing.T, dir, name string) uint64 {
	t.Helper()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	f, err := os.Create(filepath.Join(dir, name+".pprof"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := pprof.Lookup("allocs").WriteTo(f, 0); err != nil {
		t.Fatal(err)
	}
	return m.HeapInuse
}

// TestRequestCopiesMeasured sends one 32 MiB chat of 2,000 messages from the
// chat@3 client over IPC through the real endpoint to a stand-in model server,
// and writes heap profiles: before the call, while the model server holds the
// request unread, and after the answer. go tool pprof -base reads the copies
// each hop made and what each hop still held.
func TestRequestCopiesMeasured(t *testing.T) {
	dir := os.Getenv(measureCopiesDir)
	if dir == "" {
		t.Skip("set " + measureCopiesDir + " to a folder for the profiles")
	}
	runtime.MemProfileRate = 64 << 10
	s := newSizedChat(t, false, 0)
	var held uint64
	s.answers(func(w http.ResponseWriter, r *http.Request) {
		held = writeHeapProfile(t, dir, "held")
		//unchecked: the stand-in reads the body only to free the sender
		io.Copy(io.Discard, r.Body)
		sendText(w, "ok")
	})
	texts := longTexts(2000, 32*mib)
	base := writeHeapProfile(t, dir, "before")
	stop := heapPeak()
	var text string
	var end wire.ChatResult
	began := time.Now()
	allocations := allocated(func() {
		text, end = s.reply(t, s.start(t, "measured", texts...))
		emptied(t, s.provider.Requests(), s.caller)
	})
	took := time.Since(began)
	peak := stop()
	after := writeHeapProfile(t, dir, "after")
	if text != "ok" || end.Outcome != wire.ChatResultOutcomeCompleted {
		t.Fatalf("answered %q %+v", text, end)
	}
	t.Logf("MEASURE inuse MiB: before %d, held at the host %d, peak %d, after %d; allocated %d MiB in %v (request content 32)",
		base/mib, held/mib, peak/mib, after/mib, allocations/mib, took.Round(time.Millisecond))
	runtime.KeepAlive(texts)
}

// allocated is the heap bytes f allocates.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// TestLargeChatFrameCopies spells a 32 MiB chat of 2,000 escaped messages and
// reads its envelope back. Through the client's Start, spelling it allocated
// about fifteen times its size and reading the envelope seven times: strings
// grew a quarter at a time and were decoded only to be skipped. Reading the
// envelope is now one copy, the arguments it carries.
func TestLargeChatFrameCopies(t *testing.T) {
	s := &sizedChat{epoch: "e"}
	request := s.request("copies", longTexts(2000, 32*mib)...)
	var frame []byte
	spelling := allocated(func() { frame = spelled(t, request) })
	if len(frame) < 32*mib {
		t.Fatalf("the frame is %d bytes", len(frame))
	}
	var name string
	var err error
	reading := allocated(func() { name, err = wire.ServiceName(frame) })
	if err != nil || name != "abstraction.inference/chat@3" {
		t.Fatalf("read %q %v", name, err)
	}
	t.Logf("a frame of %d MiB: spelled with %d MiB, its envelope read with %d MiB", len(frame)/mib, spelling/mib, reading/mib)
	if most := uint64(7 * len(frame)); spelling > most {
		t.Errorf("spelling allocated %d MiB, at most %d", spelling/mib, most/mib)
	}
	if most := uint64(3 * len(frame) / 2); reading > most {
		t.Errorf("reading the envelope allocated %d MiB, at most %d", reading/mib, most/mib)
	}
}

// TestSmallRequestMeasured sends 200 chats of 100 KiB, one after another,
// and logs the time and heap bytes each took, so a change to the request path
// shows whether small requests became slower.
func TestSmallRequestMeasured(t *testing.T) {
	if os.Getenv(measureCopiesDir) == "" {
		t.Skip("set " + measureCopiesDir + " to measure")
	}
	s := newSizedChat(t, false, 0)
	texts := longTexts(10, 100<<10)
	const runs = 200
	began := time.Now()
	allocations := allocated(func() {
		for i := range runs {
			if text, end := s.reply(t, s.start(t, fmt.Sprintf("small-%d", i), texts...)); text != "ok" || end.Outcome != wire.ChatResultOutcomeCompleted {
				t.Fatalf("answered %q %+v", text, end)
			}
		}
	})
	t.Logf("MEASURE a 100 KiB chat: %v and %d KiB allocated each", (time.Since(began) / runs).Round(time.Microsecond), allocations/runs>>10)
}
