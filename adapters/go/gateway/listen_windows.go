package gateway

import (
	"context"
	"errors"
	"net"
	"syscall"
)

// soExclusiveAddrUse is Winsock's SO_EXCLUSIVEADDRUSE, defined as
// ((int)(~SO_REUSEADDR)).
const soExclusiveAddrUse = ^syscall.SO_REUSEADDR

// listenExclusive listens on address in network ("tcp4" or "tcp6") with
// SO_EXCLUSIVEADDRUSE set before bind. No other socket can bind the
// window's port on that address while OA holds it, including one that sets
// SO_REUSEADDR.
func listenExclusive(network, address string) (net.Listener, error) {
	lc := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
		var optionErr error
		if err := c.Control(func(fd uintptr) {
			optionErr = syscall.SetsockoptInt(syscall.Handle(fd), syscall.SOL_SOCKET, soExclusiveAddrUse, 1)
		}); err != nil {
			return err
		}
		return optionErr
	}}
	return lc.Listen(context.Background(), network, address)
}

// familyUnavailable reports a listen error that says the machine has no
// such address family or address: WSAEAFNOSUPPORT, WSAEADDRNOTAVAIL or
// WSAEPROTONOSUPPORT.
func familyUnavailable(err error) bool {
	return errors.Is(err, syscall.Errno(10047)) || errors.Is(err, syscall.Errno(10049)) || errors.Is(err, syscall.Errno(10043))
}

// addressInUse reports a listen error that says another socket holds the
// address: WSAEADDRINUSE, or WSAEACCES when that socket holds it
// exclusively.
func addressInUse(err error) bool {
	return errors.Is(err, syscall.Errno(10048)) || errors.Is(err, syscall.Errno(10013))
}
