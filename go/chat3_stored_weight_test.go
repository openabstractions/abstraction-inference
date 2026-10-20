package inference

import (
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestStoredListsCountAgainstTheCallersShare holds a decoded stored list
// against the caller's share of request memory, as a received frame is.
// With the share taken by other requests, Start answers busy and sends
// nothing; once the share is free the same chat goes through.
func TestStoredListsCountAgainstTheCallersShare(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireOpenAICompatible, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	var list []byte
	for i := range 4000 {
		message := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "words"}}}
		if i > 0 {
			list = append(list, ',')
		}
		list = append(list, wire.EncodeChatMessageAt(&message, 1)...)
	}
	encoded := append(append([]byte{'['}, list...), ']')
	weight := RequestWeight(encoded)
	if weight <= int64(listen.DefaultMaxFrame) {
		t.Fatalf("a list of weight %d is never counted", weight)
	}
	request := chat4HostedRequest(t, client)
	request.Content.MessageLists = []string{store.put(encoded)}

	// Other requests of this caller hold all but less than the list's weight.
	share := listen.CallerOf(&identity.Peer{})
	held := int64(0)
	var releases []func()
	for step := int64(32 << 20); step > int64(listen.DefaultMaxFrame); step /= 2 {
		for {
			release, err := f.provider.Requests().Take(share, step)
			if err != nil {
				break
			}
			held += step
			releases = append(releases, release)
		}
	}
	start, err := client.Start(request)
	if err != nil || start.Outcome != wire.ChatStartOutcomeUnavailable || start.Reason != requestBusyReason || len(f.up.posts()) != 0 {
		t.Fatalf("with %d MiB of the share held: %+v %v, %d posts", held>>20, start, err, len(f.up.posts()))
	}
	for _, release := range releases {
		release()
	}
	request.Identity.Key = "after"
	start, err = client.Start(request)
	if err != nil || start.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("with the share free: %+v %v", start, err)
	}
	select {
	case <-f.provider.visible(caller, start.Request).finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if len(f.up.posts()) != 1 {
		t.Fatalf("%d posts", len(f.up.posts()))
	}
}
