package inference

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"sync/atomic"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// audioHeadBytes is how many leading bytes the media check of a recording
// reads (inputprofile.AudioMatches).
const audioHeadBytes = 12

// recordingReadStep is the most a stored recording reads from the store at
// once, and the most it holds back until the next read or its digest check.
const recordingReadStep = 64 << 10

// errRecordingChanged ends an upload whose bytes do not match the digest
// the request named.
var errRecordingChanged = errors.New("inference: the stored recording does not match its digest")

// streamsAudio reports whether a transcription route of kind sends a stored
// recording as it reads it, holding none of it whole: the OpenAI-compatible
// multipart route and Deepgram's raw body, when the store opens a stream.
// Every other route reads the recording whole, charged.
func (p *Provider) streamsAudio(kind string) bool {
	return p.cfg.OpenContent != nil && transcriptionKindOf[kind].streams
}

// streamedRecording is a stored recording read as a hosted route sends it. Its
// media type is checked on its first bytes when it opens. Its digest is
// checked as the bytes pass: it holds back the last chunk it read until the
// store shows more or the digest holds, so a recording that does not match
// ends its upload before the host has all of it, and the host never answers
// it. It holds at most two read steps.
type streamedRecording struct {
	r      io.ReadCloser
	digest string
	// size is the stored size the store named, -1 when it named none.
	size int64
	sum  hash.Hash
	// pending is sent next; held waits for the next read or the check.
	pending, held []byte
	bufs          [2][]byte
	next          int
	eof, done     bool
	err           error
	// mismatch is set once the bytes did not match the digest, by the
	// goroutine that sends the body; the call reads it after the send.
	mismatch atomic.Bool
	// sent counts the bytes handed to the host, by the same goroutine.
	sent atomic.Int64
}

// openAudio opens the recording req names for a route that streams it,
// with the same authorization as resolveAudio, and checks its media type on
// its first bytes. Nothing of it is charged: it is never held whole.
func (p *Provider) openAudio(ctx context.Context, subject Subject, req wire.TranscriptionRequest) (*streamedRecording, wire.StartOutcome, string) {
	r, outcome := p.cfg.OpenContent(WithInputProfile(ctx, InputAudio), subject, req.AudioDigest)
	if ctx.Err() != nil {
		if r != nil {
			//unchecked: a read-only stream given up before its first byte
			r.Close()
		}
		return nil, wire.StartOutcomeUnavailable, "content:unavailable"
	}
	switch outcome {
	case ContentResolved:
	case ContentUnknown:
		return nil, wire.StartOutcomeInvalid, "content:unknown"
	case ContentIsText:
		return nil, wire.StartOutcomeInvalid, "part:audio"
	case ContentForbidden:
		p.askInput(ctx, subject, InputAudio)
		return nil, wire.StartOutcomeForbidden, "content:read:forbidden"
	default:
		return nil, wire.StartOutcomeUnavailable, "content:unavailable"
	}
	if r == nil {
		return nil, wire.StartOutcomeUnavailable, "content:unavailable"
	}
	s := &streamedRecording{r: r, digest: req.AudioDigest, size: -1, sum: sha256.New()}
	if sized, ok := r.(interface{ Size() int64 }); ok {
		s.size = sized.Size()
	}
	head := make([]byte, audioHeadBytes)
	n, err := io.ReadFull(r, head)
	switch {
	case err == nil:
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		s.eof = true
	default:
		s.close()
		return nil, wire.StartOutcomeUnavailable, "content:unavailable"
	}
	s.held = head[:n]
	s.sum.Write(s.held)
	// A recording the store ended within its head is checked whole now.
	if s.eof && contentdigest.Hex(s.sum.Sum(nil)) != s.digest {
		s.close()
		return nil, wire.StartOutcomeInvalid, "content:digest"
	}
	if !audioMatches(s.held, req.MediaType) {
		s.close()
		return nil, wire.StartOutcomeInvalid, "content:media-type"
	}
	return s, 0, ""
}

func (s *streamedRecording) Read(p []byte) (int, error) {
	for len(s.pending) == 0 {
		switch {
		case s.err != nil:
			return 0, s.err
		case s.done:
			return 0, io.EOF
		}
		s.fill()
	}
	n := copy(p, s.pending)
	s.pending = s.pending[n:]
	s.sent.Add(int64(n))
	return n, nil
}

// fill moves the held chunk to pending once the store shows more, or at
// the store's end once the digest holds.
func (s *streamedRecording) fill() {
	if s.eof {
		if contentdigest.Hex(s.sum.Sum(nil)) != s.digest {
			s.mismatch.Store(true)
			s.err = errRecordingChanged
			return
		}
		s.pending, s.held, s.done = s.held, nil, true
		return
	}
	// The buffer read into is never the one held.
	if s.bufs[s.next] == nil {
		s.bufs[s.next] = make([]byte, recordingReadStep)
	}
	buf := s.bufs[s.next]
	n, err := s.r.Read(buf)
	if n > 0 {
		s.sum.Write(buf[:n])
		s.pending, s.held = s.held, buf[:n]
		s.next = 1 - s.next
	}
	switch {
	case errors.Is(err, io.EOF):
		s.eof = true
	case err != nil:
		s.err = err
	}
}

// changed reports whether the upload ended because the bytes did not match
// the digest.
func (s *streamedRecording) changed() bool { return s != nil && s.mismatch.Load() }

// close closes the store's stream; a nil recording has none.
func (s *streamedRecording) close() {
	if s == nil || s.r == nil {
		return
	}
	//unchecked: a read-only stream; nothing is lost when its close fails
	s.r.Close()
	s.r = nil
}
