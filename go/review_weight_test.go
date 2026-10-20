package inference

import (
	"bytes"
	"runtime"
	"testing"
)

// TestReviewStoredListDecodedWeight: a stored list is weighed before it is
// decoded. A 1 MiB list of tiny parts decodes into many times its
// size; the weight the caller's share is charged covers that decoding.
func TestReviewStoredListDecodedWeight(t *testing.T) {
	part := []byte(`{"kind":"text","text":""}`)
	var list bytes.Buffer
	list.WriteByte('[')
	for list.Len() < 1<<20-8192 {
		if list.Len() > 1 {
			list.WriteByte(',')
		}
		list.WriteString(`{"role":"user","parts":[`)
		for i := 0; i < 4000 && list.Len() < 1<<20-8192; i++ {
			if i > 0 {
				list.WriteByte(',')
			}
			list.Write(part)
		}
		list.WriteString(`]}`)
	}
	list.WriteByte(']')
	encoded := list.Bytes()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	messages, ok := decodeChatMessageList(encoded)
	runtime.ReadMemStats(&after)
	if !ok || len(messages) == 0 {
		t.Fatal("does not decode")
	}
	grew := after.TotalAlloc - before.TotalAlloc
	weight := RequestWeight(encoded)
	t.Logf("list %d bytes, decoded allocation %d bytes (%.1fx), weight %d (%.1fx)", len(encoded), grew, float64(grew)/float64(len(encoded)), weight, float64(weight)/float64(len(encoded)))
	if uint64(weight) < grew {
		t.Fatalf("a %d-byte list is charged %d but decodes into %d bytes", len(encoded), weight, grew)
	}
}
