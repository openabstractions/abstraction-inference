package inference

import (
	"os"
	"testing"

	"github.com/openabstractions/abstraction-inference/go/internal/personfolders"
)

// The oa_xpctest build (xpc_hook_test.go) replaces these with xpctest's: on
// macOS the tests then run inside a launchd job that owns an isolated XPC
// namespace. Other builds run in place on the stream transport.
var (
	xpcMain              = func(run func() int) int { return run() }
	xpcEndpointFor       = func(string) (string, bool) { return "", false }
	xpcSecondEndpointFor = func(string) (string, bool) { return "", false }
)

// TestMain runs this package's tests with the person's per-user folders
// inside a temporary folder (personfolders.Main).
func TestMain(m *testing.M) {
	os.Exit(xpcMain(func() int { return personfolders.Main(m) }))
}
