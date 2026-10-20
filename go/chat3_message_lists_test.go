package inference

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"os"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// TestMessageListsMatchTheSharedFixture reads the lists and part digests the
// client libraries test against: the runtime decodes each list, writes the
// same bytes again from its messages, and finds each digest.
func TestMessageListsMatchTheSharedFixture(t *testing.T) {
	raw, err := os.ReadFile(privateInput(t, "..", "..", "..", "conformance", "clients", "inference", "message_lists.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Lists []struct {
			Encoded string
			Digest  string
		}
		PartDigests []struct {
			Text   string
			Digest string
		} `json:"part_digests"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Lists) == 0 || len(fixture.PartDigests) == 0 {
		t.Fatal("the fixture holds no lists or part digests")
	}
	digest := func(b []byte) string {
		sum := sha256.Sum256(b)
		return contentdigest.Hex(sum[:])
	}
	for i, list := range fixture.Lists {
		messages, ok := decodeChatMessageList([]byte(list.Encoded))
		if !ok {
			t.Fatalf("list %d does not decode", i)
		}
		again := []byte{'['}
		for j := range messages {
			if j > 0 {
				again = append(again, ',')
			}
			again = append(again, wire.EncodeChatMessageAt(&messages[j], 1)...)
		}
		again = append(again, ']')
		if !bytes.Equal(again, []byte(list.Encoded)) {
			t.Fatalf("list %d encodes again as\n%s", i, again)
		}
		if got := digest(again); got != list.Digest {
			t.Fatalf("list %d digest %s, fixture %s", i, got, list.Digest)
		}
	}
	for i, part := range fixture.PartDigests {
		if got := digest([]byte(part.Text)); got != part.Digest {
			t.Fatalf("part %d digest %s, fixture %s", i, got, part.Digest)
		}
	}
}
