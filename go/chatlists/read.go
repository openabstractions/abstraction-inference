package chatlists

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/openabstractions/abstraction-facade/go-core/jsonstream"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// ErrNotTheList is a stored list of another form or digest than its name
// says, or a list past one frame that holds more than one item.
var ErrNotTheList = errors.New("chatlists: the stored list differs from its digest or form")

// PieceBytes is how many bytes of a message's parts ReadMessages hands on at
// once, and the step a list is read in.
const PieceBytes = 64 << 10

// maxParts is the most parts one message holds.
const maxParts = 4096

// ReadMessages reads the stored message list named digest from src as it
// arrives. Each message's parts go to each in pieces of about PieceBytes,
// every piece but a message's last with more set, so memory holds one part
// and one piece. The last piece carries the message's reasoning replay: a
// list carries everything an inline message carries. A list past frame bytes holds one message. The digest is
// checked at the list's end: an error there follows pieces already handed
// on. A source error is returned wrapped; anything else wrong with the list
// is ErrNotTheList.
func ReadMessages(src io.Reader, digest string, frame int, each func(m *wire.ChatMessage, more bool) error) error {
	var buf bytes.Buffer
	return readList(src, digest, frame, func(d *jsonstream.Reader) error {
		var piece wire.ChatMessage
		var role bool
		var reasoning []wire.ChatReplay
		parts, replays, pending := 0, 0, 0
		err := d.Object(func(key string) error {
			switch key {
			case "role":
				s, err := d.String()
				if err != nil {
					return err
				}
				if piece.Role, role = wire.ParseRole(s); !role {
					return ErrNotTheList
				}
				return nil
			case "parts":
				// A generated client writes role first; parts handed on
				// before it would carry none.
				if !role {
					return ErrNotTheList
				}
				return d.Array(func(int) error {
					buf.Reset()
					if err := d.Copy(&buf, frame, nil); err != nil {
						return err
					}
					part, _, err := wire.DecodeChatInputPartAt(buf.Bytes(), 3, 64)
					if err != nil {
						return ErrNotTheList
					}
					if parts++; parts+replays > maxParts {
						return ErrNotTheList
					}
					if pending >= PieceBytes {
						if err := each(&piece, true); err != nil {
							return err
						}
						piece.Parts, pending = piece.Parts[:0], 0
					}
					piece.Parts = append(piece.Parts, *part)
					pending += buf.Len()
					return nil
				})
			case "reasoning":
				return d.Array(func(int) error {
					buf.Reset()
					if err := d.Copy(&buf, frame, nil); err != nil {
						return err
					}
					replay, _, err := wire.DecodeChatReplayAt(buf.Bytes(), 3, 64)
					if err != nil {
						return ErrNotTheList
					}
					if replays++; parts+replays > maxParts {
						return ErrNotTheList
					}
					reasoning = append(reasoning, *replay)
					return nil
				})
			}
			return ErrNotTheList
		})
		if err != nil {
			return err
		}
		if parts == 0 {
			return ErrNotTheList
		}
		piece.Reasoning = reasoning
		return each(&piece, false)
	})
}

// ReadTools reads the stored tool list named digest from src as it arrives,
// handing each tool to each whole. A list past frame bytes holds one tool.
// Errors are as ReadMessages answers them.
func ReadTools(src io.Reader, digest string, frame int, each func(t *wire.ChatTool) error) error {
	var buf bytes.Buffer
	return readList(src, digest, frame, func(d *jsonstream.Reader) error {
		buf.Reset()
		if err := d.Copy(&buf, 0, nil); err != nil {
			return err
		}
		tool, _, err := wire.DecodeChatToolAt(buf.Bytes(), 2, 64)
		if err != nil {
			return ErrNotTheList
		}
		return each(tool)
	})
}

// readList walks one stored list, an array of items each reads, checking
// the one-item rule and the digest at its end.
func readList(src io.Reader, digest string, frame int, item func(d *jsonstream.Reader) error) error {
	h := sha256.New()
	var failed error
	d := jsonstream.New(io.TeeReader(readerFunc(func(p []byte) (int, error) {
		n, err := src.Read(p)
		if err != nil && err != io.EOF {
			failed = err
		}
		return n, err
	}), h))
	items := 0
	err := d.Array(func(i int) error {
		if items++; i > 0 && d.Offset() > int64(frame) {
			return ErrNotTheList
		}
		return item(d)
	})
	if err == nil {
		if _, end := d.Kind(); end != io.EOF && end != io.ErrUnexpectedEOF {
			err = ErrNotTheList
		}
	}
	switch {
	case failed != nil:
		return fmt.Errorf("chatlists: reading a stored list: %w", failed)
	case err != nil && !errors.Is(err, ErrNotTheList) && !isListForm(err):
		return err
	case err != nil:
		return ErrNotTheList
	case items == 0 || items > 1 && d.Offset() > int64(frame):
		return ErrNotTheList
	case "sha256:"+hex.EncodeToString(h.Sum(nil)) != digest:
		return ErrNotTheList
	}
	return nil
}

// isListForm is an error of the list's own bytes.
func isListForm(err error) bool {
	var syntax *jsonstream.SyntaxError
	return errors.As(err, &syntax) || errors.Is(err, jsonstream.ErrTooLarge) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
