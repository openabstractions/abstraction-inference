package gateway

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// streamedForm is a multipart body written as it is read: file is name's
// bytes, then the text fields follow, as SDKs order them.
func streamedForm(t *testing.T, path, name, filename string, file []byte, fields map[string]string) *http.Request {
	t.Helper()
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		part, err := mw.CreateFormFile(name, filename)
		if err == nil {
			_, err = part.Write(file)
		}
		for key, value := range fields {
			if err == nil {
				err = mw.WriteField(key, value)
			}
		}
		if err == nil {
			err = mw.Close()
		}
		pw.CloseWithError(err)
	}()
	r := httptest.NewRequest(http.MethodPost, path, pr)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	return r
}

// A recording and a picture past the window's old bounds (16 MiB and 20 MiB)
// travel: each goes into a stage as it arrives, the store holds it for the
// request, and the start names it by its digest.
func TestLargeUploadsGoIntoTheStage(t *testing.T) {
	const size = 24 << 20
	digestOf := func(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

	t.Run("recording", func(t *testing.T) {
		content := &memContent{dir: t.TempDir()}
		provider := &fakeTranscriber{}
		w := &Window{cfg: Config{Chat: provider, StoreContent: content.write, StageInput: content.stage, Requests: listen.NewRequestTable()}}
		audio := append([]byte("RIFF\x24\x00\x00\x00WAVEfmt "), bytes.Repeat([]byte{7}, size)...)
		r := streamedForm(t, "/v1/audio/transcriptions", "file", "recording.wav", audio, map[string]string{"model": "whisper-1"})
		rw := httptest.NewRecorder()
		w.openAITranscription(rw, r, fixedBound{inference.Subject{Account: "account", Program: "/apps/recorder"}}, Grant{})
		if rw.Code != http.StatusOK || provider.starts != 1 {
			t.Fatalf("code %d starts %d body %s", rw.Code, provider.starts, rw.Body.String())
		}
		if provider.request.AudioDigest != digestOf(audio) || provider.request.MediaType != "audio/wav" {
			t.Fatalf("request %+v", provider.request)
		}
		stored, ok := content.blob("/apps/recorder " + digestOf(audio))
		if !ok || !bytes.Equal(stored, audio) {
			t.Fatal("the stage does not hold the recording")
		}
		if content.held() != 0 || content.openStages() != 0 {
			t.Errorf("the request still holds %d objects and %d stages", content.held(), content.openStages())
		}
	})

	t.Run("picture", func(t *testing.T) {
		content := &memContent{dir: t.TempDir()}
		output := []byte("\x89PNG\r\n\x1a\nresult")
		provider := &fakeImage{delivery: wire.Delivery{Digest: digestOf(output), MediaType: "image/png", Size: int64(len(output)), Location: "local"}}
		w := &Window{cfg: Config{Chat: provider, StoreContent: content.write, StageInput: content.stage, Requests: listen.NewRequestTable(),
			ReadContent: func(context.Context, inference.Subject, string, int64) ([]byte, inference.ContentOutcome) {
				return output, inference.ContentResolved
			}}}
		picture := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{9}, size)...)
		r := streamedForm(t, "/v1/images/edits", "image", "input.png", picture, map[string]string{"model": "gpt-image-1", "prompt": "remove the sign"})
		rw := httptest.NewRecorder()
		w.openAIImageEdit(rw, r, fixedBound{inference.Subject{Account: "account", Program: "/apps/editor"}}, Grant{Credential: "openai"})
		if rw.Code != http.StatusOK {
			t.Fatalf("code %d body %s", rw.Code, rw.Body.String())
		}
		if provider.request.ImageDigest != digestOf(picture) || provider.request.ImageMediaType != "image/png" {
			t.Fatalf("request %+v", provider.request)
		}
		if stored, ok := content.blob("/apps/editor " + digestOf(picture)); !ok || !bytes.Equal(stored, picture) {
			t.Fatal("the stage does not hold the picture")
		}
	})
}

// A client still sending its recording reads why the window refused it:
// the answer goes out before the window stops reading, and only then does
// the connection close.
func TestASlowSenderReadsTheRefusal(t *testing.T) {
	content := &memContent{refuseProfile: "audio", refuseReason: "content:write:forbidden (no grant on input:audio)"}
	w := &Window{cfg: Config{Chat: &fakeTranscriber{}, StoreContent: content.write, StageInput: content.stage, Requests: listen.NewRequestTable()}, bodyPace: bodyPace}
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w.openAITranscription(rw, r, fixedBound{inference.Subject{Account: "account", Program: "/apps/recorder"}}, Grant{})
	}))
	t.Cleanup(server.Close)
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	const boundary = "slow"
	head := "--" + boundary + "\r\nContent-Disposition: form-data; name=\"file\"; filename=\"recording.wav\"\r\n\r\nRIFF\x24\x00\x00\x00WAVEfmt " + string(make([]byte, 1024))
	fmt.Fprintf(conn, "POST /v1/audio/transcriptions HTTP/1.1\r\nHost: window\r\nContent-Type: multipart/form-data; boundary=%s\r\nContent-Length: %d\r\n\r\n%s", boundary, 64<<20, head)
	// The client goes on sending a small piece at a time, as a slow
	// upload does, until the connection ends.
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		piece := make([]byte, 4<<10)
		for {
			if _, err := conn.Write(piece); err != nil {
				return
			}
		}
	}()
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("the client got no answer: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(body, []byte("input:audio")) {
		t.Fatalf("answer %d %s", resp.StatusCode, body)
	}
	// net/http reads a "Connection: close" header into resp.Close and
	// drops it from the header map.
	if !resp.Close {
		t.Errorf("the refused upload's connection stays open: %v", resp.Header)
	}
	conn.Close()
	<-sent
}
