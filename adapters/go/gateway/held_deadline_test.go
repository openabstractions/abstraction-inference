package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
)

// A held call ends on the caller's own deadline when it comes before the
// 40 s cap (INF-W10).
func TestHeldCallFollowsCallerDeadline(t *testing.T) {
	subject := inference.Subject{Account: "acct", Program: "/apps/held"}
	var left time.Duration
	w := &Window{cfg: Config{Chat: &heldProvider{ask: true},
		Await: func(ctx context.Context, _ inference.Subject, _ []string) bool {
			deadline, _ := ctx.Deadline()
			left = time.Until(deadline)
			return false
		}}}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(`{"model":"m","prompt":"hi"}`)).WithContext(ctx)
	moved := false
	w.ollamaGenerate(httptest.NewRecorder(), r, rechecked{fixedBound{subject}, &moved}, Grant{})
	if left <= 0 || left > 3*time.Second {
		t.Fatalf("held for %v, want the caller's 3 s", left)
	}
}
