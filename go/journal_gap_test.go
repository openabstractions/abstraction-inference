package inference

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// A journal file with a number missing in the middle reads back as full pages
// numbered from the cursor, the form operator@1's client accepts, with every
// retained entry present. A missing line blanked the Activity page.
func TestJournalWithAMissingLineStillReadsAsFullPages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	j, err := OpenJournal(path, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	const written = 10
	for i := range written {
		if err := j.Append(Record{Program: `C:\app.exe`, Model: "m", Outcome: "completed", TokensIn: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.SplitAfter(data, []byte("\n"))
	if err := os.WriteFile(path, bytes.Join(append(lines[:4:4], lines[5:]...), nil), 0o600); err != nil {
		t.Fatal(err)
	}
	if j, err = OpenJournal(path, 0, nil); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(Record{Program: `C:\app.exe`, Model: "m", Outcome: "completed", TokensIn: written}); err != nil {
		t.Fatal(err)
	}
	cursor := j.Page(0, 3).Next
	var tokens []int64
	for {
		page, requests := j.Page(cursor, 3), j.Requests(cursor, 3)
		if page.Outcome != wire.AuditOutcomePage || requests.Outcome != wire.AuditOutcomePage {
			t.Fatalf("cursor %d answered %v and %v", cursor, page.Outcome, requests.Outcome)
		}
		for i, e := range page.Entries {
			if e.Sequence != cursor+int64(i) || requests.Entries[i].Entry.Sequence != e.Sequence {
				t.Fatalf("cursor %d entry %d is numbered %d", cursor, i, e.Sequence)
			}
			tokens = append(tokens, e.TokensIn)
		}
		cursor = page.Next
		if page.AtEnd {
			break
		}
	}
	if want := []int64{0, 1, 2, 3, 5, 6, 7, 8, 9, 10}; !slices.Equal(tokens, want) {
		t.Fatalf("read entries %v, want %v", tokens, want)
	}
}
