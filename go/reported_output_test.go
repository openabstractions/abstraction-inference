package inference

import (
	"encoding/json"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

func reportedMaxTokens(t *testing.T, f *fixture) int64 {
	t.Helper()
	posts := f.up.posts()
	if len(posts) == 0 {
		t.Fatal("no upstream request")
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(posts[len(posts)-1].body), &body); err != nil {
		t.Fatal(err)
	}
	tokens, ok := body["max_tokens"].(float64)
	if !ok {
		t.Fatalf("max_tokens missing: %v", body)
	}
	return int64(tokens)
}

// TestReportedOutputLimitReachesHostedChatRequests sends chat@1 and chat@3
// Anthropic requests without max_output to a model whose listing states
// max_output_tokens: the upstream request carries the model's stated limit,
// and a caller's own max_output still wins.
func TestReportedOutputLimitReachesHostedChatRequests(t *testing.T) {
	f := setup(t, router.WireAnthropicMessages, nil)
	f.up.mu.Lock()
	f.up.listing = `{"data":[{"id":"claude-sonnet-5","max_output_tokens":8192}]}`
	f.up.mu.Unlock()
	f.provider.cfg.Router.Survey()

	req := hostedRequest("anthropic")
	req.Model = "claude-sonnet-5"
	a := f.provider.Start(t.Context(), caller, req)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("chat@1 admission %+v", a)
	}
	drain(t, f.provider, caller, a.Operation)
	if got := reportedMaxTokens(t, f); got != 8192 {
		t.Fatalf("chat@1 max_tokens %d, want the model's 8192", got)
	}

	own := hostedRequest("anthropic")
	own.Model = "claude-sonnet-5"
	own.Options = &wire.Options{MaxOutput: 1234}
	a = f.provider.Start(t.Context(), caller, own)
	if a.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("chat@1 own admission %+v", a)
	}
	drain(t, f.provider, caller, a.Operation)
	if got := reportedMaxTokens(t, f); got != 1234 {
		t.Fatalf("chat@1 own max_tokens %d, want 1234", got)
	}

	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
	request := chat3HostedRequest(t, client)
	request.Target.Model = "claude-sonnet-5"
	request.Content.Credential = "anthropic"
	start, err := client.Start(request)
	if err != nil || start.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("chat@3 admission %+v %v", start, err)
	}
	select {
	case <-f.provider.visible(caller, start.Request).finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if got := reportedMaxTokens(t, f); got != 8192 {
		t.Fatalf("chat@3 max_tokens %d, want the model's 8192", got)
	}
}
