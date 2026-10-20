package inference

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"

	router "github.com/openabstractions/abstraction-router/go"
)

var coreHostKinds struct {
	once sync.Once
	err  error
}

// useCoreHostKinds loads the catalogue the installer ships into the router,
// once. The published repository lacks it, so a test that needs it skips
// there.
func useCoreHostKinds(t *testing.T) {
	t.Helper()
	path := privateInput(t, "../../../installer/engines/host-kinds.json")
	coreHostKinds.once.Do(func() { coreHostKinds.err = router.LoadHostKinds(path) })
	if coreHostKinds.err != nil {
		t.Fatal(coreHostKinds.err)
	}
}

func privateInput(t *testing.T, parts ...string) string {
	t.Helper()
	path := filepath.Join(parts...)
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			t.Skipf("%s is private-workspace input this repository does not publish; the private gate runs this check", filepath.ToSlash(path))
		}
		t.Fatal(err)
	}
	return path
}
