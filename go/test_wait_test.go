package inference

import (
	"testing"
	"time"
)

// testWait is the test's remaining time.
func testWait(t *testing.T) time.Duration {
	if deadline, ok := t.Deadline(); ok {
		return time.Until(deadline)
	}
	return 10 * time.Minute
}
