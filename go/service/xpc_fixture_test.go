package service

import (
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
)

// programProofUnavailable reports a platform where no fixture caller can be
// proven to program level: macOS outside the job's XPC namespace (ruling 11),
// or a stream transport whose ceiling stops short of listen.Program.
func programProofUnavailable() bool {
	if _, xpc := xpcEndpointFor("runtime-v1"); xpc {
		return false
	}
	return identity.CanEver(listen.Program) != nil || runtime.GOOS == "darwin"
}

// xpcSlots are the isolated XPC names a test's fixture endpoints take, in the
// order the test asks for them.
var xpcSlots = []func() (string, bool){
	func() (string, bool) { return xpcEndpointFor("inference-v1") },
	func() (string, bool) { return xpcSecondEndpointFor("inference-v1") },
	func() (string, bool) { return xpcEndpointFor("inference-remote-v1") },
	func() (string, bool) { return xpcSecondEndpointFor("inference-remote-v1") },
}

var xpcSlotUse sync.Map // test name -> next slot

// xpcFixtureEndpoint names the test's next fixture endpoint in the job's XPC
// namespace. ok is false outside the job.
func xpcFixtureEndpoint(t *testing.T) (string, bool) {
	t.Helper()
	if _, xpc := xpcEndpointFor("runtime-v1"); !xpc {
		return "", false
	}
	next, _ := xpcSlotUse.LoadOrStore(t.Name(), new(int))
	slot := next.(*int)
	if *slot >= len(xpcSlots) {
		t.Fatal("the test asks for more XPC fixture endpoints than the job owns")
	}
	endpoint, ok := xpcSlots[*slot]()
	*slot++
	return endpoint, ok
}

// fixtureServer is the server a fixture client expects at endpoint. Over XPC
// that is this test program running as this user; listeners and clients share
// the launchd job. Other transports name no server.
func fixtureServer(endpoint string) *listen.ServerExpectation {
	if !strings.HasPrefix(endpoint, "xpc:") {
		return nil
	}
	program, err := os.Executable()
	if err != nil {
		return nil
	}
	return &listen.ServerExpectation{Principal: identity.User{Kind: "posix", UID: os.Getuid(), GID: -1}, Program: program}
}

// skipOverXPC skips a test that needs a byte-stream transport when its
// fixtures run in the job's XPC namespace, giving why.
func skipOverXPC(t *testing.T, why string) {
	t.Helper()
	if _, xpc := xpcEndpointFor("runtime-v1"); xpc {
		t.Skip("macOS XPC: " + why)
	}
}
