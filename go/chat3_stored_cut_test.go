package inference

import (
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestStoredContentFollowsTheFrameCut refuses stored content a library
// would have sent inline: a text by digest whose message fits one frame with
// the text inline reads invalid part:text, and two lists that together fit
// one frame read invalid message_lists. Nothing reaches the upstream. A text
// whose message passes one frame inline goes through.
func TestStoredContentFollowsTheFrameCut(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireOpenAICompatible, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	list := func(messages ...wire.ChatMessage) string {
		encoded := []byte{'['}
		for i := range messages {
			if i > 0 {
				encoded = append(encoded, ',')
			}
			encoded = append(encoded, wire.EncodeChatMessageAt(&messages[i], 1)...)
		}
		return store.put(append(encoded, ']'))
	}
	said := func(text string) wire.ChatMessage {
		return wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: text}}}
	}
	byDigest := func(text string) wire.ChatMessage {
		return wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Digest: store.put([]byte(text))}}}
	}
	cases := []struct {
		name     string
		lists    []string
		messages []wire.ChatMessage
		outcome  wire.ChatStartOutcome
		reason   string
	}{
		{"small text by digest", nil, []wire.ChatMessage{byDigest(strings.Repeat("a", 1<<19))}, wire.ChatStartOutcomeInvalid, "part:text"},
		{"small text by digest in a list", []string{list(byDigest("words"))}, nil, wire.ChatStartOutcomeInvalid, "part:text"},
		{"two lists that fit one frame", []string{list(said("one")), list(said("two"))}, nil, wire.ChatStartOutcomeInvalid, "message_lists"},
		{"a text past one frame", nil, []wire.ChatMessage{byDigest(strings.Repeat("a", 1<<20))}, wire.ChatStartOutcomeAccepted, ""},
	}
	for _, c := range cases {
		request := chat4HostedRequest(t, client)
		request.Identity.Key = c.name
		request.Content.MessageLists = c.lists
		request.Content.Messages = append(c.messages, request.Content.Messages...)
		before := len(f.up.posts())
		start, err := client.Start(request)
		if err != nil || start.Outcome != c.outcome || start.Reason != c.reason {
			t.Fatalf("%s: %+v %v", c.name, start, err)
		}
		if c.outcome != wire.ChatStartOutcomeAccepted {
			if len(f.up.posts()) != before {
				t.Fatalf("%s reached the upstream", c.name)
			}
			continue
		}
		select {
		case <-f.provider.visible(caller, start.Request).finished:
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
}
