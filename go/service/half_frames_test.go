package service

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// One program's half-sent requests are bounded by its own room: each waits
// for one of its CallerShare reads, charged to it as an unread connection,
// and past its room the host turns its connections away. Another program's
// whole request runs while they are open, and when the first program's
// connections go away its room is free again.
func TestHalfSentRequestsAreBoundedByTheirCallersRoom(t *testing.T) {
	skipOverXPC(t, "it holds connections open with a partial frame header, and an XPC connection carries whole messages")
	const room = 32
	defer listen.LimitCallerRoom(room)()
	s, _, _ := serve(t, false)
	share := listen.CallerShare()
	sent := room + share + 64
	var turnedAway atomic.Int32
	connections := make([]net.Conn, 0, sent)
	defer func() {
		for _, c := range connections {
			c.Close()
		}
	}()
	for range sent {
		c, err := listen.Dial(s.endpoint)
		if err != nil {
			turnedAway.Add(1)
			continue
		}
		connections = append(connections, c)
		// A plain frame header announcing one byte that never comes.
		if _, err := c.Write([]byte{0, 0, 0, 1}); err != nil {
			turnedAway.Add(1)
			continue
		}
		go func() {
			var b [8]byte
			c.Read(b[:])
			turnedAway.Add(1)
		}()
	}
	deadline := time.NewTimer(eventWait(t))
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	over := int32(sent - room - share)
	for turnedAway.Load() < over {
		select {
		case <-deadline.C:
			t.Fatalf("%d of the program's %d half-sent requests were turned away, want at least %d past its room of %d and %d reads", turnedAway.Load(), sent, over, room, share)
		case <-tick.C:
		}
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(exe)
	if err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "other-program.exe")
	if err := os.WriteFile(other, data, 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(other, "-test.run=^TestHalfSentRequestsOtherProgram$")
	cmd.Env = append(os.Environ(), "OA_INFERENCE_OTHER_ENDPOINT="+s.endpoint)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("another program's whole request while the half-sent ones are open: %v %s", err, out)
	}
	for _, c := range connections {
		c.Close()
	}
	connections = nil
	// The program's room is free again once its connections are gone.
	for {
		if _, err := s.client.Start(request()); err == nil {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("the program's room did not come back after its connections closed")
		case <-tick.C:
		}
	}
}

// TestHalfSentRequestsOtherProgram is the other program of
// TestHalfSentRequestsAreBoundedByTheirCallersRoom: its whole request is
// answered, whatever the answer.
func TestHalfSentRequestsOtherProgram(t *testing.T) {
	endpoint := os.Getenv("OA_INFERENCE_OTHER_ENDPOINT")
	if endpoint == "" {
		return
	}
	transport := listen.FrameClient{Endpoint: endpoint, Server: fixtureServer(endpoint)}.WithDefaults(eventWait(t), MaxFrameBytes)
	// This copy is not the program the host permits: its answer is the
	// permission refusal.
	started, err := wire.NewChatClient(transport).Start(request())
	if err != nil || started.Outcome != wire.StartOutcomeNotPermitted {
		t.Fatalf("another program's whole request: %+v %v", started, err)
	}
}
