package inference

import (
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// A chat@4 request with neither messages nor message lists is invalid as
// messages:none at Start.
func TestAChatWithNoMessagesIsMessagesNone(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	client := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, client)
	request.Content.Messages = nil
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeInvalid || a.Reason != "messages:none" {
		t.Fatalf("admission %+v %v, want invalid messages:none", a, err)
	}
}
