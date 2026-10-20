package inference

import (
	"context"
	"errors"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// A wait for a withdrawn binding ends when the provider forgets its last
// retained operation, and a closed provider ends the wait with its cause.
func TestAwaitBindingOperationsEndsWhenTheLastOperationIsForgotten(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		cfg.Retention = 200 * time.Millisecond
		for _, host := range cfg.Router.Hosts() {
			host.BindingID = "withdrawn"
		}
	})
	a := f.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", a)
	}
	drain(t, f.provider, caller, a.Operation)
	if !f.provider.HasBindingOperations("withdrawn") {
		t.Fatal("the ended operation was not retained")
	}
	ctx, cancel := context.WithTimeout(context.Background(), comfyTestWait(t))
	defer cancel()
	if err := f.provider.AwaitBindingOperations(ctx, "withdrawn"); err != nil {
		t.Fatal(err)
	}
	if f.provider.HasBindingOperations("withdrawn") {
		t.Fatal("the wait ended while the operation was retained")
	}
	if err := f.provider.AwaitBindingOperations(ctx, "other"); err != nil {
		t.Fatalf("a binding without operations waited: %v", err)
	}
	var unstarted Provider
	if err := unstarted.AwaitBindingOperations(ctx, "withdrawn"); err != nil {
		t.Fatalf("a provider made without New waited: %v", err)
	}
	f2 := setup(t, router.WireOpenAICompatible, func(cfg *Config) {
		for _, host := range cfg.Router.Hosts() {
			host.BindingID = "held"
		}
	})
	b := f2.provider.Start(context.Background(), caller, hostedRequest("openrouter"))
	if b.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("admission %+v", b)
	}
	drain(t, f2.provider, caller, b.Operation)
	ended := make(chan error, 1)
	go func() { ended <- f2.provider.AwaitBindingOperations(ctx, "held") }()
	f2.provider.Close()
	if err := <-ended; !errors.Is(err, ErrProviderClosed) {
		t.Fatalf("closing the provider ended the wait with %v", err)
	}
}
