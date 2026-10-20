package inference

import (
	"runtime"
	"sync/atomic"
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

// xpcSlots are the isolated XPC names the package's native fixtures take in
// turn. A test takes the next one, so consecutive tests listen on different
// names: a closed XPC listener's name is reachable again in this process only
// after its connections drain.
var xpcSlots = []func() (string, bool){
	func() (string, bool) { return xpcEndpointFor("inference-v1") },
	func() (string, bool) { return xpcSecondEndpointFor("inference-v1") },
	func() (string, bool) { return xpcEndpointFor("inference-remote-v1") },
	func() (string, bool) { return xpcSecondEndpointFor("inference-remote-v1") },
}

var xpcNextSlot atomic.Uint32

// nativeFixtureEndpoint names the test's next native fixture endpoint: an
// isolated XPC name inside the job, and the stream endpoint for name
// elsewhere. The package's native tests run one at a time, and none holds
// more than one fixture.
func nativeFixtureEndpoint(t *testing.T, name string) string {
	t.Helper()
	if _, xpc := xpcEndpointFor("runtime-v1"); !xpc {
		return listen.Endpoint(name)
	}
	endpoint, _ := xpcSlots[int(xpcNextSlot.Add(1)-1)%len(xpcSlots)]()
	return endpoint
}
