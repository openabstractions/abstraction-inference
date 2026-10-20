package inference

import (
	"strconv"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestRememberedListLengthIsTheLengthSent starts a chat of stored lists, one
// of whose texts needs escaping, on each wire format, then the same chat with
// a list more. The second body's length comes from the lengths the first
// counted, and the upstream reads exactly the stated length both times. A
// remembered length that disagrees with what the list writes ends the body
// before its end: the call fails, no whole body passes, and the next call
// counts the list again.
func TestRememberedListLengthIsTheLengthSent(t *testing.T) {
	for _, kind := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages} {
		t.Run(kind, func(t *testing.T) {
			store := &expiringTextStore{}
			f := setup(t, kind, func(c *Config) { c.StoredText = store.open })
			// Each list passes half a frame, so no two neighbours fit one frame.
			storedList := func(text string) string {
				list := []byte{'['}
				for m := 0; len(list) < int(storedListMax/2)+1; m++ {
					message := wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: text + " " + strconv.Itoa(m)}}}
					if m > 0 {
						list = append(list, ',')
					}
					list = append(list, wire.EncodeChatMessageAt(&message, 1)...)
				}
				return store.put(append(list, ']'))
			}
			lists := []string{storedList("plain words"), storedList("quote \" back \\ line\n tab\t <tag> & \u2028 é \x01")}
			client := chat4Client(t, f.provider, caller)
			start := func(key string) {
				t.Helper()
				request := chat4HostedRequest(t, client)
				if kind == router.WireAnthropicMessages {
					request.Content.Credential = "anthropic"
				}
				request.Identity.Key = key
				request.Content.MessageLists = lists
				a, err := client.Start(request)
				if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
					t.Fatalf("admission %+v %v", a, err)
				}
				select {
				case <-f.provider.visible(caller, a.Request).finished:
				case <-t.Context().Done():
					t.Fatal(t.Context().Err())
				}
			}
			whole := func(post logged) bool {
				n, err := strconv.Atoi(post.header.Get("Content-Length"))
				return err == nil && n == len(post.body)
			}
			start("first")
			lists = append(lists, storedList("third"))
			start("second")
			posts := f.up.posts()
			if len(posts) != 2 || !whole(posts[0]) || !whole(posts[1]) || !strings.Contains(posts[1].body, `\u2028`) && !strings.Contains(posts[1].body, "\u2028") {
				t.Fatalf("posts %d, whole %v", len(posts), len(posts) == 2 && whole(posts[0]) && whole(posts[1]))
			}
			for i, digest := range lists[:2] {
				if _, ok := f.provider.listLengths.Get(listLengthKey(digest, kind, i > 0)); !ok {
					t.Fatalf("list %d has no remembered length", i)
				}
			}

			key := listLengthKey(lists[1], kind, true)
			known, _ := f.provider.listLengths.Get(key)
			f.provider.listLengths.Forget(key)
			f.provider.listLengths.Put(key, listLength{bytes: known.bytes + 1, messages: known.messages}, listLengthBytes(key))
			start("wrong")
			if records := f.logged(); len(records) == 0 || records[len(records)-1].Reason != storedLengthReason {
				t.Fatalf("records %+v", records)
			}
			if _, ok := f.provider.listLengths.Get(key); ok {
				t.Fatal("the wrong length stayed remembered")
			}
			start("again")
			// The cut body may reach the upstream's log after the next one;
			// of the two calls, exactly one body arrives whole.
			wholes := 0
			for _, post := range f.up.posts()[2:] {
				if whole(post) {
					wholes++
				}
			}
			if wholes != 1 {
				t.Fatalf("%d whole bodies from the wrong call and the next, want 1", wholes)
			}
		})
	}
}
