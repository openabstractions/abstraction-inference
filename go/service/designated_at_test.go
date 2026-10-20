package service

import (
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
)

// listenDesignatedAt is a designated leaf served on a named endpoint, for
// tests of the host's admission and services in one process. Production
// serves a designated leaf on the runtime leaf alone (ListenDesignatedLeaf).
func listenDesignatedAt(endpoint string, provider *inference.Provider, placement inference.ExecutionPlacement, programs ...string) (*Host, error) {
	allowed, err := designatedPrograms(programs)
	if err != nil {
		return nil, err
	}
	if err := checkHost(provider, placement); err != nil {
		return nil, err
	}
	l, err := listen.ListenFramed(endpoint, listen.Program)
	if err != nil {
		return nil, err
	}
	h, err := newHost(l, provider, placement, inference.ExecutionBinding{}, true)
	if err != nil {
		return nil, err
	}
	h.designated = allowed
	return h, nil
}
