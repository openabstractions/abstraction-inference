package service

import (
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// storeLists cuts messages into closed lists of at most one frame, oldest
// first, as a client library does, puts each in the
// stand-in store and returns their digests.
func (s *sizedChat) storeLists(t *testing.T, messages []wire.ChatMessage) []string {
	t.Helper()
	dir := t.TempDir()
	var digests []string
	var list []byte
	closeList := func() {
		if len(list) == 0 {
			return
		}
		list = append(list, ']')
		digests = append(digests, s.storeText(t, dir, list))
		list = nil
	}
	for i := range messages {
		encoded := wire.EncodeChatMessageAt(&messages[i], 1)
		if len(list)+len(encoded)+2 > 1<<20 {
			closeList()
		}
		if len(list) == 0 {
			list = append(list, '[')
		} else {
			list = append(list, ',')
		}
		list = append(list, encoded...)
	}
	closeList()
	return digests
}

// storeText puts data in the stand-in store and returns its digest.
func (s *sizedChat) storeText(t *testing.T, dir string, data []byte) string {
	t.Helper()
	sum := sha256.Sum256(data)
	digest := contentdigest.Hex(sum[:])
	path := filepath.Join(dir, strings.TrimPrefix(digest, "sha256:"))
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	s.stored.Store(digest, path)
	return digest
}

func userMessages(texts []string) []wire.ChatMessage {
	messages := make([]wire.ChatMessage, len(texts))
	for i, text := range texts {
		messages[i] = wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: text}}}
	}
	return messages
}

// TestStoredChatArrivesWhole first sends a 100 KiB chat, which reads no
// stored text. It then sends 8 MiB in 4,000 messages through the real
// client, endpoint and runtime: every message but the newest travels in
// stored lists, and the stand-in host receives every message, in order and
// byte-equal, in a body of the length the runtime stated. A list the store
// lacks reads content:unknown and nothing reaches the host.
func TestStoredChatArrivesWhole(t *testing.T) {
	s := newSizedChat(t, false, 0)
	small := s.request("small", longTexts(10, 100<<10)...)
	a, err := s.chat.Start(t.Context(), small)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start small: %+v %v", a, err)
	}
	if text, _ := s.reply(t, a.Request); text != "ok" || s.storedReads.Load() != 0 {
		t.Fatalf("a 100 KiB chat answered %q and read stored text %d times", text, s.storedReads.Load())
	}
	texts := longTexts(4000, 8*mib)
	var got []string
	var stated, sent int64
	s.answers(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		stated, sent = r.ContentLength, int64(len(raw))
		var body struct {
			Messages []struct{ Content string } `json:"messages"`
		}
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Error(err)
		}
		for _, m := range body.Messages {
			got = append(got, m.Content)
		}
		sendText(w, "ok")
	})
	request := chatversion.Up(s.request("stored", texts[len(texts)-1]))
	request.Content.MessageLists = s.storeLists(t, userMessages(texts[:len(texts)-1]))
	if len(request.Content.MessageLists) < 8 {
		t.Fatalf("%d lists", len(request.Content.MessageLists))
	}
	reads := s.storedReads.Load()
	a, err = s.chat.StartV4(t.Context(), request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start: %+v %v", a, err)
	}
	if text, end := s.reply(t, a.Request); text != "ok" || end.Outcome != wire.ChatResultOutcomeCompleted {
		t.Fatalf("answered %q %+v", text, end)
	}
	// The body goes counted, and each list is read three times: checked,
	// counted, then sent.
	if len(got) != len(texts) || stated != sent || sent == 0 {
		t.Fatalf("the host received %d messages in %d bytes, stated %d", len(got), sent, stated)
	}
	if read := s.storedReads.Load() - reads; read != int32(3*len(request.Content.MessageLists)) {
		t.Fatalf("%d lists read %d times", len(request.Content.MessageLists), read)
	}
	for i := range texts {
		if got[i] != texts[i] {
			t.Fatalf("message %d differs", i)
		}
	}

	posts := s.posts.Load()
	missing := chatversion.Up(s.request("missing", "next"))
	missing.Content.MessageLists = []string{"sha256:" + "00000000000000000000000000000000000000000000000000000000000000ab"}
	a, err = s.chat.StartV4(t.Context(), missing)
	if err != nil || a.Outcome != wire.ChatStartOutcomeInvalid || a.Reason != "content:unknown" || s.posts.Load() != posts {
		t.Fatalf("a missing list: %+v %v, %d posts", a, err, s.posts.Load()-posts)
	}
}

// TestStoredChatMemoryIsFlat sends a stored chat of 8 MiB and one of 32 MiB.
// The runtime holds one list and one write step at a time, so the larger
// chat's peak stays within 4 MiB of the smaller one's.
func TestStoredChatMemoryIsFlat(t *testing.T) {
	s := newSizedChat(t, false, 0)
	var received atomic.Int64
	s.answers(func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		received.Store(n)
		sendText(w, "ok")
	})
	peakOf := func(key string, size int) (uint64, uint64, time.Duration) {
		texts := longTexts(size/(2*1024), size)
		request := chatversion.Up(s.request(key, "newest"))
		request.Content.MessageLists = s.storeLists(t, userMessages(texts))
		texts = nil
		runtime.GC()
		var base runtime.MemStats
		runtime.ReadMemStats(&base)
		stop := heapPeak()
		began := time.Now()
		var after runtime.MemStats
		a, err := s.chat.StartV4(t.Context(), request)
		if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
			t.Fatalf("start %s: %+v %v", key, a, err)
		}
		if text, end := s.reply(t, a.Request); text != "ok" || end.Outcome != wire.ChatResultOutcomeCompleted {
			t.Fatalf("%s answered %q %+v", key, text, end)
		}
		took := time.Since(began)
		peak := stop()
		runtime.ReadMemStats(&after)
		if received.Load() < int64(size) {
			t.Fatalf("%s: the host received %d bytes", key, received.Load())
		}
		return peak - min(peak, base.HeapInuse), after.TotalAlloc - base.TotalAlloc, took
	}
	small, smallAllocated, smallTook := peakOf("small", 8*mib)
	large, largeAllocated, largeTook := peakOf("large", 32*mib)
	t.Logf("MEASURE peak HeapInuse above the start, allocated, time: 8 MiB chat %d KiB, %d MiB, %v; 32 MiB chat %d KiB, %d MiB, %v",
		small>>10, smallAllocated>>20, smallTook.Round(time.Millisecond), large>>10, largeAllocated>>20, largeTook.Round(time.Millisecond))
	if large > small+4*mib {
		t.Fatalf("the 32 MiB chat peaked %d KiB above the 8 MiB chat's %d KiB", large>>10, small>>10)
	}
}

// TestStoredPartsArriveWhole sends a 3 MiB tool result, a 2 MiB tool call's
// arguments and a 2 MiB text by digest, inline and inside a stored list,
// through the real client, endpoint and runtime. The stand-in host receives
// each byte-equal in its place, and a part whose stored bytes are not UTF-8
// reads invalid before anything reaches the host.
func TestStoredPartsArriveWhole(t *testing.T) {
	s := newSizedChat(t, false, 0)
	dir := t.TempDir()
	result := strings.Repeat("résultat \"<\u2028\n", 3*mib/16)
	arguments := `{"path":"` + strings.Repeat("é/x", 2*mib/4) + `"}`
	said := strings.Repeat("words ", 2*mib/6)
	type body struct {
		Messages []struct {
			Role      string
			Content   json.RawMessage
			ToolCalls []struct {
				Function struct{ Arguments string }
			} `json:"tool_calls"`
		}
	}
	var got body
	s.answers(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil || r.ContentLength != int64(len(raw)) {
			t.Errorf("read %d of %d: %v", len(raw), r.ContentLength, err)
		}
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Error(err)
		}
		sendText(w, "ok")
	})
	stored := []wire.ChatMessage{
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Digest: s.storeText(t, dir, []byte(said))}}},
		{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolCall, CallID: "c1", Name: "write", Digest: s.storeText(t, dir, []byte(arguments))}}},
	}
	request := chatversion.Up(s.request("parts"))
	request.Content.MessageLists = s.storeLists(t, stored)
	request.Content.Messages = []wire.ChatMessage{
		{Role: wire.RoleTool, Parts: []wire.ChatInputPart{{Kind: wire.PartKindToolResult, CallID: "c1", Digest: s.storeText(t, dir, []byte(result))}}},
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "go on"}}},
	}
	a, err := s.chat.StartV4(t.Context(), request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start: %+v %v", a, err)
	}
	if text, end := s.reply(t, a.Request); text != "ok" || end.Outcome != wire.ChatResultOutcomeCompleted {
		t.Fatalf("answered %q %+v", text, end)
	}
	if len(got.Messages) != 4 {
		t.Fatalf("%d messages", len(got.Messages))
	}
	var first string
	if err := json.Unmarshal(got.Messages[0].Content, &first); err != nil || first != said {
		t.Fatalf("the stored text arrived as %d bytes: %v", len(first), err)
	}
	if calls := got.Messages[1].ToolCalls; len(calls) != 1 || calls[0].Function.Arguments != arguments {
		t.Fatalf("the stored arguments arrived as %d calls", len(calls))
	}
	var content string
	if err := json.Unmarshal(got.Messages[2].Content, &content); err != nil || got.Messages[2].Role != "tool" || content != result {
		t.Fatalf("the stored tool result arrived as %s %d bytes: %v", got.Messages[2].Role, len(content), err)
	}

	posts := s.posts.Load()
	broken := chatversion.Up(s.request("broken", "next"))
	broken.Content.Messages[0].Parts[0] = wire.ChatInputPart{Kind: wire.PartKindText, Digest: s.storeText(t, dir, []byte("a\xff"))}
	a, err = s.chat.StartV4(t.Context(), broken)
	if err != nil || a.Outcome != wire.ChatStartOutcomeInvalid || a.Reason != "content:text" || s.posts.Load() != posts {
		t.Fatalf("a stored text that is not UTF-8: %+v %v, %d posts", a, err, s.posts.Load()-posts)
	}
}
