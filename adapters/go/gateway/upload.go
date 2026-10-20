package gateway

// Multipart uploads read as they arrive. A
// file part of a transcription or a picture edit goes into a stage while it
// is read (Config.StageInput), so the window holds one buffer of it. Without
// a stage the body is read whole and counted against the caller's share of
// the request table, and its files are stored through StoreContent at Start.
// No size of the window's own bounds a file: the host's limits pass through.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	"github.com/openabstractions/abstraction-inference/go/inputprofile"
)

// defaultShare is the caller's share of a request table of the defaults,
// the bound of a window built without New.
var defaultShare = listen.NewRequestTable().CallerShareBytes()

// bodyShare bounds a body the window reads whole: the caller's share of
// the request table, which counts the body as it arrives.
func (w *Window) bodyShare() int64 {
	if w.cfg.Requests == nil {
		return defaultShare
	}
	return w.cfg.Requests.CallerShareBytes()
}

// formFile is one file part of a form: its first bytes, its size and its
// digest. data holds the whole file when the window keeps no stage; a
// staged file is stored and held for the request already.
type formFile struct {
	head   []byte
	data   []byte
	size   int64
	digest string
	staged bool
}

// form is a multipart body: its text fields and its file parts by name.
type form struct {
	fields   map[string][]string
	files    map[string]*formFile
	releases []func()
}

// field is the first value of the text field name.
func (f *form) field(name string) string { return first(f.fields[name]) }

// release gives up the request's hold on the files it stored. It may run
// more than once.
func (f *form) release() {
	for _, release := range f.releases {
		release()
	}
	f.releases = nil
}

// storeForm stores the files names the window keeps whole, inside the start's hold:
// a store refused for want of an input profile holds for its question like
// a refused start. It is nil when every file is staged.
func (w *Window) storeForm(b Bound, f *form, names ...string) func(context.Context) inference.ContentOutcome {
	var whole []*formFile
	for _, name := range names {
		if file := f.files[name]; file != nil && !file.staged {
			whole = append(whole, file)
		}
	}
	if len(whole) == 0 {
		return nil
	}
	return func(ctx context.Context) inference.ContentOutcome {
		for _, file := range whole {
			if outcome := w.cfg.StoreContent(ctx, b.Subject(), file.digest, file.data); outcome != inference.ContentResolved {
				return outcome
			}
		}
		return inference.ContentResolved
	}
}

// formError is why a form was not read. field names a part the form got
// wrong; stored and reason are the store's refusal of a file; body is the
// body's own failure, answered by refuseSize when it is about size or pace.
type formError struct {
	field  string
	stored inference.ContentOutcome
	reason string
	body   error
}

// readForm reads r's multipart body for b. files maps each file part's
// name to its input profile; a file part of another name, or one named
// twice, is a field error. Text fields together stay within one frame, the
// Start that carries them. The caller runs the form's release when the
// request ends.
func (w *Window) readForm(rw http.ResponseWriter, r *http.Request, b Bound, files map[string]string) (*form, *formError) {
	f := &form{fields: map[string][]string{}, files: map[string]*formFile{}}
	staged := w.cfg.StageInput != nil
	if staged {
		body := r.Body
		r.Body = struct {
			io.Reader
			io.Closer
		}{&pacedBody{from: body, pace: func() { w.paceBody(rw) }}, body}
		w.paceBody(rw)
		//unchecked: a writer without read deadlines has none to clear
		defer http.NewResponseController(rw).SetReadDeadline(time.Time{})
	} else {
		data, err := w.readWeighed(rw, r, b, w.bodyShare())
		if err != nil {
			return nil, &formError{body: err}
		}
		// The files are read out of the counted body, and the body is
		// dropped once they are: the files then stand in its count.
		r.Body = io.NopCloser(bytes.NewReader(data))
		defer func() { r.Body = http.NoBody }()
	}
	fail := func(e *formError) (*form, *formError) {
		f.release()
		if staged {
			// The answer goes out before anything more is read: a
			// connection that closes after its reply is never drained
			// first (net/http), and a client still sending reads the
			// answer before the close.
			rw.Header().Set("Connection", "close")
		}
		return nil, e
	}
	reader, err := r.MultipartReader()
	if err != nil {
		return fail(&formError{field: "multipart"})
	}
	ctx := routed(r.Context(), b)
	admitted := map[string]bool{}
	var fieldBytes int64
	for {
		part, next := reader.NextPart()
		if errors.Is(next, io.EOF) {
			return f, nil
		}
		if next != nil {
			return fail(bodyOrField(next, "multipart"))
		}
		name := part.FormName()
		profile, isFile := files[name]
		if !isFile {
			raw, err := io.ReadAll(io.LimitReader(part, int64(chatFrame)-fieldBytes+1))
			//unchecked: mime/multipart.Part.Close always returns nil
			part.Close()
			if err != nil {
				return fail(bodyOrField(err, "multipart"))
			}
			if fieldBytes += int64(len(raw)); fieldBytes > int64(chatFrame) {
				return fail(&formError{field: name})
			}
			f.fields[name] = append(f.fields[name], string(raw))
			continue
		}
		if f.files[name] != nil {
			//unchecked: mime/multipart.Part.Close always returns nil
			part.Close()
			return fail(&formError{field: name})
		}
		file, e := w.readFormFile(rw, r, ctx, b, f, part, profile, admitted)
		//unchecked: mime/multipart.Part.Close always returns nil
		part.Close()
		if e != nil {
			return fail(e)
		}
		f.files[name] = file
	}
}

// readFormFile reads one file part: into a stage when the window keeps
// one, else whole. A staged file is stored before the start names it. The
// store records it as request input of its program before it publishes it,
// and the input sweep removes it once its writer's identity retention has
// passed and no request names it: a file whose start never came, for a
// runtime that stopped in between, goes that way. A staging never
// committed is removed at the next start.
func (w *Window) readFormFile(rw http.ResponseWriter, r *http.Request, ctx context.Context, b Bound, f *form, part *multipart.Part, profile string, admitted map[string]bool) (*formFile, *formError) {
	head := make([]byte, inputprofile.HeadBytes)
	n, err := io.ReadFull(part, head)
	head = head[:n]
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, bodyOrField(err, "multipart")
	}
	file := &formFile{head: head}
	if w.cfg.StageInput == nil {
		rest, err := io.ReadAll(part)
		if err != nil {
			return nil, bodyOrField(err, "multipart")
		}
		file.data = append(head, rest...)
		file.size, file.digest = int64(len(file.data)), gatewayDigest(file.data)
		return file, nil
	}
	if n == 0 {
		return file, nil
	}
	stage, outcome, reason, _ := w.openInput(rw, r, ctx, b, f.field("model"), profile, head, admitted[profile])
	if outcome != inference.ContentResolved {
		return nil, &formError{stored: outcome, reason: reason}
	}
	admitted[profile] = true
	written, err := io.Copy(stage, io.MultiReader(bytes.NewReader(head), part))
	if err != nil {
		stage.Discard()
		if errors.Is(err, ErrStoreRefused) {
			return nil, &formError{stored: inference.ContentTooLarge, reason: err.Error()}
		}
		return nil, bodyOrField(err, "multipart")
	}
	digest, release, outcome := stage.Commit(ctx)
	if outcome != inference.ContentResolved {
		return nil, &formError{stored: outcome, reason: storeRefusedReason}
	}
	if release != nil {
		f.releases = append(f.releases, release)
	}
	file.size, file.digest, file.staged = written, digest, true
	return file, nil
}

// bodyOrField is a failure while reading a part: the body's own when it
// stopped arriving or the caller's share refused it, else the form's.
func bodyOrField(err error, field string) *formError {
	var over *http.MaxBytesError
	if errors.Is(err, listen.ErrRequestBusy) || errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &over) {
		return &formError{body: err}
	}
	return &formError{field: field}
}

// answerForm answers a form that was not read for its body: too large,
// busy or stopped arriving. It reports whether it answered.
func (w *Window) answerForm(rw http.ResponseWriter, r *http.Request, e *formError) bool {
	if e.body == nil {
		return false
	}
	if w.refuseSize(rw, r, w.bodyShare(), e.body, writeError) {
		return true
	}
	writeError(rw, http.StatusBadRequest, "invalid", fmt.Sprintf("the request body is not a multipart form: %s", e.body))
	return true
}
