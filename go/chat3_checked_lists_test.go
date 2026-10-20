package inference

import (
	"context"
	"io"
	"strconv"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestSecondStartDecodesOnlyTheNewList starts a chat of 100 stored lists,
// then the same chat with one list more: the second Start decodes only the
// new list. A remembered list grants no right to use it: once the store no
// longer lets this program read the lists, the same Start is refused.
func TestSecondStartDecodesOnlyTheNewList(t *testing.T) {
	store := &expiringTextStore{}
	owner, denied := caller, false
	open := func(ctx context.Context, subject Subject, digest string) (io.ReadCloser, ContentOutcome) {
		if denied {
			return nil, ContentUnknown
		}
		return store.open(ctx, subject, digest)
	}
	held := 0
	hold := func(subject Subject, digests []string) ([]int64, func()) {
		sizes := make([]int64, len(digests))
		for i, digest := range digests {
			store.mu.Lock()
			data, ok := store.objects[digest]
			store.mu.Unlock()
			sizes[i] = int64(len(data))
			if denied || !ok {
				sizes[i] = -1
			}
		}
		held++
		return sizes, func() { held-- }
	}
	f := setup(t, router.WireOpenAICompatible, func(c *Config) { c.StoredText, c.HoldStoredText = open, hold })
	decoded := 0
	decode := decodeStoredList
	decodeStoredList = func(encoded []byte) ([]wire.ChatMessage, bool) { decoded++; return decode(encoded) }
	t.Cleanup(func() { decodeStoredList = decode })

	// Each list passes half a frame, so no two neighbours fit one frame.
	storedList := func(i int) string {
		var list []byte
		for m := 0; len(list) < int(storedListMax/2)+1; m++ {
			message := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "list " + strconv.Itoa(i) + " words words words words words words words words"}}}
			if m > 0 {
				list = append(list, ',')
			}
			list = append(list, wire.EncodeChatMessageAt(&message, 1)...)
		}
		return store.put(append(append([]byte{'['}, list...), ']'))
	}
	var lists []string
	for i := range 100 {
		lists = append(lists, storedList(i))
	}
	client := chat4Client(t, f.provider, owner)
	start := func(client *wire.ChatV4Client, key string, lists []string) wire.ChatAdmission {
		t.Helper()
		request := chat4HostedRequest(t, client)
		request.Identity.Key = key
		request.Content.MessageLists = lists
		admission, err := client.Start(request)
		if err != nil {
			t.Fatal(err)
		}
		if admission.Outcome == wire.ChatStartOutcomeAccepted {
			select {
			case <-f.provider.visible(owner, admission.Request).finished:
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
		}
		return admission
	}
	if a := start(client, "first", lists); a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("first Start: %+v", a)
	}
	before := decoded
	lists = append(lists, storedList(100))
	if a := start(client, "second", lists); a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("second Start: %+v", a)
	}
	if checked := decoded - before; checked != 1 {
		t.Fatalf("the second Start decoded %d lists to check them, want 1", checked)
	}
	if held != 0 {
		t.Fatalf("%d holds outlive their Start", held)
	}
	denied = true
	if a := start(client, "denied", lists); a.Outcome != wire.ChatStartOutcomeInvalid || a.Reason != "content:unknown" {
		t.Fatalf("lists this program may no longer read: %+v", a)
	}
}
