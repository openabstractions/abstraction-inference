package inference

import (
	"context"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// runHostedChat runs one hosted chat@3 request to its end and returns the
// completed record.
func runHostedChat(t *testing.T, f *fixture) Record {
	t.Helper()
	records := collectRecords(f.provider)
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, context.Background()}})
	request := chat3HostedRequest(t, client)
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start: %+v %v", a, err)
	}
	var cursor int64
	ended := false
	for steps := 0; steps < 100 && !ended; steps++ {
		page, err := client.Observe(a.Request, cursor, 256, 65536, 1000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observe: %+v %v", page, err)
		}
		cursor = page.Next
		for _, event := range page.Events {
			if event.End != nil {
				ended = true
			}
		}
	}
	if !ended {
		t.Fatal("chat did not end")
	}
	for ; t.Context().Err() == nil; time.Sleep(10 * time.Millisecond) {
		records.mu.Lock()
		got := append([]Record(nil), records.records...)
		records.mu.Unlock()
		for _, rec := range got {
			if rec.ChatVersion == 3 && rec.Outcome == "completed" {
				return rec
			}
		}
	}
	t.Fatal("no completed record")
	return Record{}
}

// A hosted server's last stream part reports how much of the input came from
// its cache; the record keeps that count.
func TestChat3RecordKeepsHostedCacheReadTokens(t *testing.T) {
	for _, fragment := range []string{`, "prompt_cache_hit_tokens":900`, `, "prompt_tokens_details":{"cached_tokens":900}`} {
		f := setup(t, router.WireOpenAICompatible, nil)
		f.up.input, f.up.output, f.up.cacheUsage = 1000, 50, fragment
		rec := runHostedChat(t, f)
		if rec.ChatUsage == nil || rec.ChatUsage.CacheRead == nil || *rec.ChatUsage.CacheRead != 900 {
			t.Fatalf("cache read %v for %s", rec.ChatUsage, fragment)
		}
	}
}

// A server that reports nothing leaves the field out; it does not write 0.
func TestChat3RecordLeavesUnreportedCacheReadOut(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	f.up.input, f.up.output = 1000, 50
	rec := runHostedChat(t, f)
	if rec.ChatUsage == nil || rec.ChatUsage.CacheRead != nil {
		t.Fatalf("cache read %v", rec.ChatUsage)
	}
}
