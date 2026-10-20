package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"testing"
	"time"
	"unsafe"

	inference "github.com/openabstractions/abstraction-inference/go"
)

// exclusiveWindow listens a fixture window on address and serves it until
// the test ends or the window is closed.
func exclusiveWindow(t *testing.T, address string) *Window {
	t.Helper()
	w, err := Listen(address, Config{Chat: nopChat{}, Account: "a",
		Keys: func(context.Context, inference.Subject, string) (Grant, string) { return Grant{}, KeyUnknown },
		Bind: func(net.Conn, time.Time) (Bound, error) {
			return fixedBound{subject: inference.Subject{Account: "a", Program: "fixture"}}, nil
		}})
	if err != nil {
		t.Fatalf("listen %s: %v", address, err)
	}
	served := make(chan error, 1)
	go func() { served <- w.Serve(context.Background()) }()
	t.Cleanup(func() {
		w.Close()
		<-served
	})
	return w
}

// windowPort is the port the window holds on 127.0.0.1.
func windowPort(t *testing.T, w *Window) int {
	t.Helper()
	_, port, err := net.SplitHostPort(w.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// reuseBind opens a raw TCP socket that sets SO_REUSEADDR and binds it to
// 127.0.0.1:port, the way a program that means to take the port over would.
func reuseBind(port int) error {
	return reuseBindTo(syscall.AF_INET, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}})
}

// reuseBind6 is reuseBind on [::1]:port.
func reuseBind6(port int) error {
	return reuseBindTo(syscall.AF_INET6, &syscall.SockaddrInet6{Port: port, Addr: [16]byte{15: 1}})
}

func reuseBindTo(family int, address syscall.Sockaddr) error {
	fd, err := syscall.Socket(family, syscall.SOCK_STREAM, syscall.IPPROTO_TCP)
	if err != nil {
		return err
	}
	//unchecked: the probe socket is closed at once; it carried no data
	defer syscall.Closesocket(fd)
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		return err
	}
	return syscall.Bind(fd, address)
}

// serveOne sends one request on a fresh connection and reads the answer.
// The connection stays open for the caller to close, or for the window's
// Close to cut.
func serveOne(t *testing.T, w *Window) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp4", w.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(c, "GET /v1/models HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer oalk-any\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	if n, err := c.Read(buf); err != nil || n == 0 {
		t.Fatalf("no answer from the window: %v", err)
	}
	return c
}

// exclusiveOption reads SO_EXCLUSIVEADDRUSE from each of the window's
// sockets, 127.0.0.1 and [::1], and returns the value they share.
func exclusiveOption(t *testing.T, w *Window) int32 {
	t.Helper()
	if len(w.listeners) != 2 {
		t.Fatalf("the window holds %d addresses, want 127.0.0.1 and [::1]", len(w.listeners))
	}
	var values []int32
	for _, l := range w.listeners {
		tcp, ok := l.(*boundListener).Listener.(*net.TCPListener)
		if !ok {
			t.Fatalf("the window's listener is %T", l.(*boundListener).Listener)
		}
		values = append(values, listenerExclusive(t, tcp))
	}
	if values[0] != values[1] {
		t.Fatalf("SO_EXCLUSIVEADDRUSE reads %d on 127.0.0.1 and %d on [::1]", values[0], values[1])
	}
	return values[0]
}

// listenerExclusive reads SO_EXCLUSIVEADDRUSE from a TCP listener's socket.
func listenerExclusive(t *testing.T, tcp *net.TCPListener) int32 {
	t.Helper()
	raw, err := tcp.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var value int32
	var optionErr error
	if err := raw.Control(func(fd uintptr) {
		size := int32(unsafe.Sizeof(value))
		optionErr = syscall.Getsockopt(syscall.Handle(fd), syscall.SOL_SOCKET, int32(soExclusiveAddrUse), (*byte)(unsafe.Pointer(&value)), &size)
	}); err != nil {
		t.Fatal(err)
	}
	if optionErr != nil {
		t.Fatal(optionErr)
	}
	return value
}

// The window's sockets on 127.0.0.1 and [::1] carry SO_EXCLUSIVEADDRUSE,
// and while the window holds its port another socket of the same user that
// sets SO_REUSEADDR cannot bind it on either address. Some Windows builds also refuse that bind on a plain listener's port;
// the log records what this one does.
func TestAnotherSocketCannotTakeTheWindowsPort(t *testing.T) {
	plain, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// The read tells the two sockets apart: a plain listener reads 0.
	if got := listenerExclusive(t, plain.(*net.TCPListener)); got != 0 {
		t.Fatalf("SO_EXCLUSIVEADDRUSE on a plain listener reads %d, want 0", got)
	}
	plainErr := reuseBind(plain.Addr().(*net.TCPAddr).Port)
	plain.Close()
	t.Logf("SO_REUSEADDR bind on a port held by a plain listener: %v", plainErr)

	w := exclusiveWindow(t, "127.0.0.1:0")
	if got := exclusiveOption(t, w); got != 1 {
		t.Fatalf("SO_EXCLUSIVEADDRUSE on the window's socket reads %d, want 1", got)
	}
	for family, bind := range map[string]func(int) error{"127.0.0.1": reuseBind, "[::1]": reuseBind6} {
		err = bind(windowPort(t, w))
		if err == nil {
			t.Fatalf("a socket with SO_REUSEADDR bound the window's port on %s", family)
		}
		t.Logf("SO_REUSEADDR bind on the window's port on %s: %v", family, err)
		// WSAEADDRINUSE or WSAEACCES.
		if !errors.Is(err, syscall.Errno(10048)) && !errors.Is(err, syscall.Errno(10013)) {
			t.Fatalf("the second bind on %s failed for another reason: %v", family, err)
		}
	}
	// The window still answers on its port.
	serveOne(t, w).Close()
}

// The window listens again on the same port at once after OA closes it: with
// no connection, after a client closed its served connection, and after the
// window's Close cut a served keep-alive connection.
func TestTheWindowListensAgainRightAfterClose(t *testing.T) {
	for _, phase := range []string{"idle", "client closed first", "window closed first"} {
		t.Run(phase, func(t *testing.T) {
			first := exclusiveWindow(t, "127.0.0.1:0")
			address := first.Addr().String()
			var held net.Conn
			switch phase {
			case "client closed first":
				serveOne(t, first).Close()
			case "window closed first":
				held = serveOne(t, first)
				defer held.Close()
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			second := exclusiveWindow(t, address)
			if second.Addr().String() != address {
				t.Fatalf("reopened on %s, want %s", second.Addr(), address)
			}
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + address + "/v1/models")
			if err != nil {
				t.Fatalf("the reopened window does not answer: %v", err)
			}
			resp.Body.Close()
			if got := exclusiveOption(t, second); got != 1 {
				t.Fatalf("SO_EXCLUSIVEADDRUSE on the reopened window reads %d, want 1", got)
			}
			if err := reuseBind(windowPort(t, second)); err == nil {
				t.Fatal("a socket with SO_REUSEADDR bound the reopened window's port")
			}
			if err := reuseBind6(windowPort(t, second)); err == nil {
				t.Fatal("a socket with SO_REUSEADDR bound the reopened window's port on [::1]")
			}
		})
	}
}
