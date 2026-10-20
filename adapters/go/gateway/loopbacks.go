package gateway

import (
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
)

// The window holds its port on both loopback addresses (ruling 2026-11-24
// item 43, INF-W15): 127.0.0.1:<port> and [::1]:<port>, each with the
// platform's exclusive bind. A client of localhost resolves to either, and
// each one reaches OA under the same guards and binding.

// listenOn opens one loopback listener with the platform's exclusive bind;
// tests replace it to stand for a machine without IPv6.
var listenOn = listenExclusive

// anyPortAttempts bounds how often a window asked for port 0 draws a new
// port because another program holds [::1] on the one 127.0.0.1 drew.
const anyPortAttempts = 16

// listenLoopbacks holds port on 127.0.0.1 and then on [::1]. Port 0 draws
// a port both addresses can hold. When the machine cannot bind [::1] at
// all, which a bind of [::1]:0 confirms, the window holds 127.0.0.1 alone
// and missing is that bind's error.
// When another program holds either address the window does not open, and
// the error names the address and that program.
func listenLoopbacks(port int) (listeners []net.Listener, missing error, err error) {
	for attempt := 1; ; attempt++ {
		v4, err := listenOn("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			return nil, nil, heldBy("127.0.0.1", port, err)
		}
		held := v4.Addr().(*net.TCPAddr).Port
		v6, err := listenOn("tcp6", net.JoinHostPort("::1", strconv.Itoa(held)))
		switch {
		case err == nil:
			return []net.Listener{v4, v6}, nil, nil
		case familyUnavailable(err) && !ipv6Loopback():
			return []net.Listener{v4}, err, nil
		}
		//unchecked: the IPv4 listener is released unused; the [::1] failure is the error returned or retried
		v4.Close()
		if port == 0 && attempt < anyPortAttempts && addressInUse(err) {
			continue
		}
		return nil, nil, heldBy("::1", held, err)
	}
}

// ipv6Loopback reports whether this machine can bind IPv6 loopback at all.
func ipv6Loopback() bool {
	l, err := listenOn("tcp6", "[::1]:0")
	if err != nil {
		return false
	}
	//unchecked: a probe listener closed at once; it accepted nothing
	l.Close()
	return true
}

// heldBy is the error of a loopback address the window could not bind: the
// address and, when something listens there, the program the socket-owner
// binding names.
func heldBy(host string, port int, err error) error {
	address := net.JoinHostPort(host, strconv.Itoa(port))
	if port == 0 || !addressInUse(err) {
		return fmt.Errorf("gateway: %s: %w", address, err)
	}
	owner, found := portOwner(address)
	if !found {
		return fmt.Errorf("gateway: %s cannot be bound and no program listens there; the system holds or reserves the port: %w", address, err)
	}
	return fmt.Errorf("gateway: %s is held by %s; the window opens once that program lets the port go: %w", address, owner, err)
}

// ownerWait bounds the dial portOwner makes to the listening address.
const ownerWait = time.Second

// portOwner names the program that listens on address: the identity
// binding of a dialed loopback connection's listening end
// (BindLoopbackServer), or the process id the socket-owner table names when
// that binding cannot name it, as on Linux before the holder has accepted
// the connection (identity.ErrPeerPending). The connection sends no byte.
// found is false when nothing answers there and no table names a listener.
func portOwner(address string) (name string, found bool) {
	conn, err := net.DialTimeout("tcp", address, ownerWait)
	if err == nil {
		defer conn.Close()
		b, err := identity.BindLoopbackServer(conn, &identity.Options{ConnectedAt: time.Now(), SkipCodeSignature: true})
		if err == nil {
			peer := b.Captured()
			//unchecked: the binding named its peer already; closing it releases a process handle and reports nothing more
			b.Close()
			path, _ := peer.Path.Get()
			process, _ := peer.Process.Get()
			if path != "" {
				return fmt.Sprintf("%s (pid %d)", path, process.PID), true
			}
		}
	}
	want, perr := netip.ParseAddrPort(address)
	if sockets, serr := identity.Sockets(); perr == nil && serr == nil {
		for _, s := range sockets {
			addr := s.Addr.Unmap()
			if s.Proto == "tcp" && s.Port == int(want.Port()) && s.PID > 0 && (addr == want.Addr() || addr.IsUnspecified() && addr.Is4() == want.Addr().Is4()) {
				return fmt.Sprintf("process %d", s.PID), true
			}
		}
	}
	return "another program", err == nil
}
