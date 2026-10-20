package inference

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
)

// formBody is a multipart body whose files are read in place: the request
// sends a file's bytes from the buffer the call already holds and charged
// (inputCharge), or from a stream as it reads it, and keeps no second copy
// of them. Its own buffer holds the part headers and fields.
type formBody struct {
	buf    bytes.Buffer
	writer *multipart.Writer
	pieces []formPiece
}

// formPiece is one piece of a form body: bytes, or a stream of size bytes
// (-1 when unknown) that is read once.
type formPiece struct {
	data   []byte
	stream io.Reader
	size   int64
}

func newFormBody() *formBody {
	f := &formBody{}
	f.writer = multipart.NewWriter(&f.buf)
	return f
}

// cut moves what the writer wrote so far into its own piece.
func (f *formBody) cut() {
	if f.buf.Len() > 0 {
		f.pieces = append(f.pieces, formPiece{data: bytes.Clone(f.buf.Bytes())})
		f.buf.Reset()
	}
}

// field adds the text field name.
func (f *formBody) field(name, value string) {
	//unchecked: the writer writes into a bytes.Buffer, whose Write never fails
	_ = f.writer.WriteField(name, value)
}

// file adds a file part of header whose bytes are data, sent in place.
func (f *formBody) file(header textproto.MIMEHeader, data []byte) {
	//unchecked: the writer writes into a bytes.Buffer, whose Write never fails
	_, _ = f.writer.CreatePart(header)
	f.cut()
	f.pieces = append(f.pieces, formPiece{data: data})
}

// fileStream adds a file part of header whose size bytes (-1 when unknown)
// are read from r as the request is sent. The body is then read once: the
// request cannot be sent again.
func (f *formBody) fileStream(header textproto.MIMEHeader, r io.Reader, size int64) {
	//unchecked: the writer writes into a bytes.Buffer, whose Write never fails
	_, _ = f.writer.CreatePart(header)
	f.cut()
	f.pieces = append(f.pieces, formPiece{stream: r, size: size})
}

// request is a request of method to address carrying the body, its length
// stated and its content type set.
func (f *formBody) request(ctx context.Context, method, address string) (*http.Request, error) {
	//unchecked: the writer writes into a bytes.Buffer, whose Write never fails
	_ = f.writer.Close()
	f.cut()
	streamed := false
	read := func() io.Reader {
		readers := make([]io.Reader, len(f.pieces))
		for i, piece := range f.pieces {
			if piece.stream != nil {
				readers[i], streamed = piece.stream, true
			} else {
				readers[i] = bytes.NewReader(piece.data)
			}
		}
		return io.MultiReader(readers...)
	}
	req, err := http.NewRequestWithContext(ctx, method, address, read())
	if err != nil {
		return nil, err
	}
	req.ContentLength = 0
	for _, piece := range f.pieces {
		switch {
		case piece.stream == nil:
			req.ContentLength += int64(len(piece.data))
		case piece.size >= 0:
			req.ContentLength += piece.size
		default:
			// A stream of unknown size sends the body chunked.
			req.ContentLength = -1
		}
		if req.ContentLength < 0 {
			break
		}
	}
	if !streamed {
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(read()), nil }
	}
	req.Header.Set("Content-Type", f.writer.FormDataContentType())
	return req, nil
}
