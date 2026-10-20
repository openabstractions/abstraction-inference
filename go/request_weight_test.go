package inference

import (
	"bytes"
	"testing"
)

// TestRequestWeight counts structure outside strings on whole, escaped and
// malformed frames, and allocates nothing.
func TestRequestWeight(t *testing.T) {
	for _, c := range []struct {
		frame                        string
		objects, arraysAndSeparators int64
	}{
		{``, 0, 0},
		{`{"a":[1,2,{}]}`, 2, 3},
		{`{"a":"{[,\"{[,","b":0}`, 1, 1},
		{`{"a":"\\","b":[]}`, 1, 2},
		{`["\\\"{",{}]`, 1, 2},
		{`"{{{{`, 0, 0},
		{`"\`, 0, 0},
		{`\"{"`, 0, 0},
		{`}}]]{{,[`, 2, 2},
		{"\xff{\x00,\"\xff{\"{", 2, 1},
	} {
		want := int64(len(c.frame)) + 512*c.objects + 128*c.arraysAndSeparators
		if got := RequestWeight([]byte(c.frame)); got != want {
			t.Errorf("%q weighs %d, want %d", c.frame, got, want)
		}
	}
	frame := bytes.Repeat([]byte(`{"kind":"text","text":"a\"b"},`), 1000)
	if n := testing.AllocsPerRun(10, func() { RequestWeight(frame) }); n != 0 {
		t.Errorf("%v allocations", n)
	}
}

// FuzzRequestWeight compares the pass with a count that removes strings first.
func FuzzRequestWeight(f *testing.F) {
	for _, s := range []string{`{"a":"\\\"{","b":[1,2]}`, `"\`, `\\"{`, `[["`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, frame []byte) {
		var outside []byte
		for rest := frame; len(rest) > 0; {
			open := bytes.IndexByte(rest, '"')
			if open < 0 {
				outside = append(outside, rest...)
				break
			}
			outside, rest = append(outside, rest[:open]...), rest[open+1:]
			end := 0
			for end < len(rest) && rest[end] != '"' {
				if rest[end] == '\\' {
					end++
				}
				end++
			}
			rest = rest[min(end+1, len(rest)):]
		}
		want := int64(len(frame)) + 512*int64(bytes.Count(outside, []byte("{"))) +
			128*int64(bytes.Count(outside, []byte("["))+bytes.Count(outside, []byte(",")))
		if got := RequestWeight(frame); got != want {
			t.Fatalf("%q weighs %d, want %d", frame, got, want)
		}
	})
}
