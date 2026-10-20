//go:build windows

package inference

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
)

func TestNativeChatPermissionCommitRefusesTheHeldPeerAfterExit(t *testing.T) {
	const childEndpoint = "OA_CHAT_PERMISSION_EXIT_FIXTURE_ENDPOINT"
	if endpoint := os.Getenv(childEndpoint); endpoint != "" {
		conn, err := listen.Dial(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := listen.WriteFrameTo(conn, []byte("{}"), 4096); err != nil {
			t.Fatal(err)
		}
		var release [1]byte
		if _, err := io.ReadFull(os.Stdin, release[:]); err != nil {
			t.Fatal(err)
		}
		return
	}
	const fixtureBudget = 8 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), fixtureBudget)
	defer cancel()
	endpoint := listen.Endpoint("inf-caller-exit-" + fixtureSuffix())
	listener, err := listen.ListenFramed(endpoint, listen.Program)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, self, "-test.run=^TestNativeChatPermissionCommitRefusesTheHeldPeerAfterExit$")
	child.Env = append(os.Environ(), childEndpoint+"="+endpoint)
	release, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer release.Close()
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			cancel()
			_ = child.Wait()
		}
	}()
	type receivedFrame struct {
		frame *listen.FramedCall
		err   error
	}
	incoming := make(chan receivedFrame)
	go func() {
		conn, err := listener.Accept()
		var frame *listen.FramedCall
		if err == nil {
			frame, err = listen.ReceiveFramed(ctx, conn, listen.Program, 4096)
			if err != nil {
				_ = conn.Close()
			}
		}
		select {
		case incoming <- receivedFrame{frame: frame, err: err}:
		case <-ctx.Done():
			if frame != nil {
				_ = frame.Close()
			}
		}
	}()
	var incomingCall receivedFrame
	select {
	case incomingCall = <-incoming:
	case <-ctx.Done():
		t.Fatal("the fixture caller did not deliver a bound frame")
	}
	if incomingCall.err != nil {
		t.Fatal(incomingCall.err)
	}
	defer incomingCall.frame.Close()
	peer, err := incomingCall.frame.Peer()
	if err != nil {
		t.Fatal(err)
	}
	bound, err := identity.SubjectOf(peer, listen.Program)
	if err != nil {
		t.Fatal(err)
	}
	subject := Subject{Account: bound.Account, Program: bound.Program}
	evidence, err := captureNativeChatEvidence(incomingCall.frame, subject)
	if err != nil {
		t.Fatal(err)
	}
	native := newNativeChatCaller(evidence, subject, func() {})
	defer native.close()
	if err := incomingCall.frame.Close(); err != nil {
		t.Fatal(err)
	}
	op := &operation{chat3: &chat3Run{nativeCaller: native}}
	generation := native.newest.Load()
	capture := op.captureChatPermission(evidence.peer)
	if !capture.current() {
		t.Fatal("the captured child was not initially live")
	}
	path := filepath.Join(t.TempDir(), "permission-record")
	if err := os.WriteFile(path, []byte("prior"), 0o600); err != nil {
		t.Fatal(err)
	}
	refused := errors.New("fixture caller ended")
	guarded := cas.WithCommitCheck(ctx, func() error {
		if capture.current() {
			return nil
		}
		return refused
	})
	err = cas.ChangeLimitContext(guarded, path, 32, func([]byte) ([]byte, error) {
		if _, err := release.Write([]byte{1}); err != nil {
			return nil, err
		}
		err := child.Wait()
		waited = true
		if err != nil {
			return nil, err
		}
		if native.newest.Load() != generation {
			t.Fatal("the capture changed before the final commit check")
		}
		return []byte("proposed"), nil
	})
	if !errors.Is(err, refused) {
		t.Fatalf("the silent exit did not refuse replacement: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "prior" {
		t.Fatalf("exited caller changed the retained record: %q %v", data, err)
	}
	if native.newest.Load() != generation {
		t.Fatal("the commit check should observe exit without refreshing the capture")
	}
}
