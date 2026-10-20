package inference

import (
	"encoding/json"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestASystemOnlyListKeepsTheBodysLengthOnLaterTurns starts the same
// Anthropic chat twice: a list holding only a system message, then a list
// with the user's words. The system list writes no entry of messages, so
// the second turn's remembered lengths put no comma ahead of the next list,
// and the host reads a whole JSON body both times.
func TestASystemOnlyListKeepsTheBodysLengthOnLaterTurns(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireAnthropicMessages, func(c *Config) { c.StoredText = store.open })
	encode := func(m wire.ChatMessage) string {
		return store.put(append(append([]byte{'['}, wire.EncodeChatMessageAt(&m, 1)...), ']'))
	}
	system := wire.ChatMessage{Role: wire.RoleSystem, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: strings.Repeat("s", int(storedListMax)/2)}}}
	user := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: strings.Repeat("u", int(storedListMax)/2+16)}}}
	client := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, client)
	request.Content.Credential = "anthropic"
	request.Content.Messages = []wire.ChatMessage{{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "go on"}}}}
	request.Content.MessageLists = []string{encode(system), encode(user)}
	for _, key := range []string{"first", "second"} {
		request.Identity.Key = key
		a, err := client.Start(request)
		if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
			t.Fatalf("%s admission %+v %v", key, a, err)
		}
		select {
		case <-f.provider.visible(caller, a.Request).finished:
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
	posts := f.up.posts()
	if len(posts) != 2 {
		t.Fatalf("%d posts, want 2", len(posts))
	}
	for i, post := range posts {
		if !json.Valid([]byte(post.body)) {
			t.Fatalf("post %d is no whole JSON body (%d bytes)", i, len(post.body))
		}
	}
}
