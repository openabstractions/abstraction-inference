package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// A Start whose caller leaves after admission, while the model already reads
// the request, leaves one operation: the retry under the same key finds it,
// the model was asked once, and it received every message whole.
func TestStartCutAfterAdmissionRetryFindsTheOneOperation(t *testing.T) {
	s := newSizedChat(t, false, 0)
	texts := longTexts(4, 4*mib)
	received := make(chan []string, 1)
	sent, open := make(chan struct{}), make(chan struct{})
	var asked atomic.Int32
	s.answers(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		raw, err := io.ReadAll(r.Body)
		if err == nil {
			err = json.Unmarshal(raw, &body)
		}
		var got []string
		for _, m := range body.Messages {
			got = append(got, m.Content)
		}
		asked.Add(1)
		select {
		case received <- got:
			close(sent)
		default:
		}
		select {
		case <-open:
		case <-r.Context().Done():
			return
		}
		sendText(w, "ok")
	})
	call, leave := context.WithCancel(t.Context())
	cut := make(chan error, 1)
	go func() {
		_, err := s.chat.Start(call, s.request("key", texts...))
		cut <- err
	}()
	select {
	case <-sent:
	case <-t.Context().Done():
		t.Fatal("the model was not asked")
	}
	leave()
	//unchecked: the cut Start may or may not have its answer; the retry decides
	<-cut
	again, err := s.chat.Start(t.Context(), s.request("key", texts...))
	if err != nil || again.Outcome != wire.ChatStartOutcomeAccepted || again.Request == "" {
		t.Fatalf("the retry: %+v %v", again, err)
	}
	close(open)
	if text, _ := s.reply(t, again.Request); text != "ok" {
		t.Fatalf("the operation answered %q", text)
	}
	if n := asked.Load(); n != 1 {
		t.Fatalf("the model was asked %d times", n)
	}
	got := <-received
	if len(got) != len(texts) {
		t.Fatalf("the model received %d messages of %d", len(got), len(texts))
	}
	for i := range texts {
		if got[i] != texts[i] {
			t.Fatalf("message %d arrived with %d bytes of %d", i, len(got[i]), len(texts[i]))
		}
	}
}
