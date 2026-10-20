package inference

import (
	"context"
	"testing"

	router "github.com/openabstractions/abstraction-router/go"
)

// A job plans on a context with no caller deadline; its selection asks the
// integration reader without waiting and carries the reason back at once.
func TestJobSelectionDoesNotWaitForAnIntegrationUpdate(t *testing.T) {
	p, err := New(Config{Router: router.New(),
		Decide: func(context.Context, Subject, string, string) (string, error) { return "allowed", nil },
		Apply:  func(context.Context, Subject, string, string, string) (map[string]string, string) { return nil, "" },
		AwaitIntegration: func(ctx context.Context, profile string, _ <-chan struct{}) (bool, string) {
			if IntegrationWaitAllowed(ctx) {
				<-ctx.Done()
			}
			return false, integrationUpdatePrefix + "comfyui"
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	host, _, why := p.pickAmong(withoutIntegrationWait(t.Context()), "comfyui/flux", nil, "", router.ProfileImage, nil)
	if host != nil || why != "integration_update:comfyui" {
		t.Fatalf("a job's selection: host %v, reason %q", host, why)
	}
	if refusal(0, why).Outcome.String() != "unavailable" {
		t.Fatalf("the reason's outcome: %v", refusal(0, why).Outcome)
	}
}
