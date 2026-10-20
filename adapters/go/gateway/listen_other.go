//go:build !windows

package gateway

import (
	"errors"
	"net"
	"syscall"
)

// listenExclusive listens on address in network ("tcp4" or "tcp6"). Unix
// kernels give a bound port to another socket only when both set
// SO_REUSEPORT under the same user, and Go never sets it.
func listenExclusive(network, address string) (net.Listener, error) {
	return net.Listen(network, address)
}

// familyUnavailable reports a listen error that says the machine has no
// such address family or address.
func familyUnavailable(err error) bool {
	return errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EPROTONOSUPPORT)
}

// addressInUse reports a listen error that says another socket holds the
// address.
func addressInUse(err error) bool {
	return errors.Is(err, syscall.EADDRINUSE)
}
