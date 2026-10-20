package wavfile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	pcm := []byte{1, 0, 2, 0, 3, 0, 4, 0}
	for _, f := range []Format{{1, 24000}, {2, 16000}, {1, MinRate}, {2, MaxRate}} {
		wav, err := Encode(f, pcm)
		if err != nil || len(wav) != HeaderBytes+len(pcm) {
			t.Fatalf("%+v: %d bytes, %v", f, len(wav), err)
		}
		got, samples, err := Decode(wav, 1<<20)
		if err != nil || got != f || !bytes.Equal(samples, pcm) {
			t.Fatalf("%+v: %+v % x %v", f, got, samples, err)
		}
	}
}

func TestHeaderRefusesOtherShapes(t *testing.T) {
	for _, c := range []struct {
		f Format
		n int
	}{{Format{3, 24000}, 6}, {Format{1, 7999}, 2}, {Format{1, 48001}, 2}, {Format{1, 24000}, 3}, {Format{2, 24000}, 2}, {Format{1, 24000}, -2}} {
		if _, err := Header(c.f, c.n); !errors.Is(err, ErrFormat) {
			t.Fatalf("%+v %d: %v", c.f, c.n, err)
		}
	}
}

func TestDecodeRefusesOverCap(t *testing.T) {
	wav, err := Encode(Format{1, 16000}, make([]byte, 100))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := Decode(wav, len(wav)-1); !errors.Is(err, ErrFormat) {
		t.Fatal(err)
	}
}

// Canonical writes the samples behind the 44-byte header, whatever chunks and
// fmt extension the caller's file carried.
func TestCanonicalWritesTheSamplesBehindTheHeader(t *testing.T) {
	pcm := []byte{1, 0, 2, 0, 3, 0, 4, 0}
	f := Format{2, 16000}
	plain, err := Encode(f, pcm)
	if err != nil {
		t.Fatal(err)
	}
	// The caller's file: an 18-byte fmt chunk and a LIST chunk before data.
	var in []byte
	in = append(in, plain[:12]...)
	in = append(in, "fmt "...)
	in = append(in, 18, 0, 0, 0)
	in = append(in, plain[20:36]...)
	in = append(in, 0, 0)
	in = append(in, "LIST"...)
	in = append(in, 3, 0, 0, 0, 'a', 'b', 'c', 0)
	in = append(in, plain[36:]...)
	binary.LittleEndian.PutUint32(in[4:8], uint32(len(in)-8))
	got, out, err := Canonical(in)
	if err != nil || got != f || !bytes.Equal(out, plain) {
		t.Fatalf("%+v %v: % x, want % x", got, err, out, plain)
	}
}
