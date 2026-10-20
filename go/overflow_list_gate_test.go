package inference

import (
	"context"
	"testing"

	router "github.com/openabstractions/abstraction-router/go"
)

// A request's window check reads the router's committed survey: a model
// list gate held by a running host edit or refresh never holds the request.
func TestWindowCheckReadsPastTheListGate(t *testing.T) {
	r := router.New()
	held := make(chan struct{})
	t.Cleanup(func() { close(held) })
	r.SetListGate(func(context.Context) error {
		<-held
		return nil
	})
	p := &Provider{cfg: Config{Router: r}}
	if got := p.cachedWindow("host", "model"); got != 0 {
		t.Fatalf("window %d from an empty survey", got)
	}
	if got := p.withObservedWindow(overflowReasonPrefix+"0:rest", "host", "model"); got == "" {
		t.Fatal("no reason")
	}
}
