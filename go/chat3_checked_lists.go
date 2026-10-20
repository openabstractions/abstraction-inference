package inference

import (
	"github.com/openabstractions/abstraction-facade/go-core/bydigest"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// checkedList is what checking one stored list learned from its bytes. The
// digest names those bytes, so it holds for as long as they do: the list is
// well formed, holds this many messages, and carries these system texts,
// pictures and part texts. It grants no right to use the list; each Start
// still opens the list for its own caller.
type checkedList struct {
	size     int
	messages int
	// system's places are counted from the list's first message.
	system []storedSystem
	images []wire.Message
	texts  []string
	// parts are the list's messages with a stored part text, whose texts each
	// Start checks for its own caller.
	parts []wire.ChatMessage
	// assistants and sealed are the list's seal counts (chat3SealCounts).
	assistants int
	sealed     map[string]int
	bytes      int64
}

// forgetList forgets what the source's provider remembers of the list of
// digest: its check and its lengths in each wire format.
func (s *chat3StoredSource) forgetList(digest string) {
	s.remembered.Forget(digest)
	for _, origin := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages} {
		for _, after := range []bool{false, true} {
			s.lengths.Forget(listLengthKey(digest, origin, after))
		}
	}
}

// listLength is one stored list's encoded length in a body, and how many
// messages it holds.
type listLength struct {
	bytes    int64
	messages int
	// entries is how many entries of the body's messages the list wrote;
	// a system message on Anthropic's wire writes none.
	entries int
}

// listLengths remembers stored lists' encoded lengths. The key names
// everything the encoding depends on: the list's digest, the body's wire
// format and whether a message comes ahead of the list.
type listLengths = bydigest.Remembered[listLength]

func listLengthKey(digest, origin string, after bool) string {
	if after {
		return digest + "\x00" + origin + "\x00,"
	}
	return digest + "\x00" + origin
}

func listLengthBytes(key string) int64 { return int64(96 + len(key)) }

// checkedLists remembers checked lists by digest.
type checkedLists = bydigest.Remembered[*checkedList]

// checkedListBytes is what one remembered list takes: its digests, texts and
// the encoding of the messages and pictures it keeps.
func checkedListBytes(c *checkedList) int64 {
	n := int64(128 + 71*len(c.texts) + 48*len(c.sealed))
	for _, s := range c.system {
		n += 16
		switch v := s.text.(type) {
		case string:
			n += int64(len(v))
		case chat3StoredText:
			n += int64(len(v))
		}
	}
	for i := range c.parts {
		n += int64(len(wire.EncodeChatMessageAt(&c.parts[i], 1)))
	}
	for _, m := range c.images {
		for _, p := range m.Parts {
			n += int64(64 + len(p.Text) + len(p.Digest) + len(p.MediaType))
		}
	}
	return n
}
