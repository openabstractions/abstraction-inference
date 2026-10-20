package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/client"
	router "github.com/openabstractions/abstraction-router/go"
)

const (
	mib = 1 << 20
	// unreadAnswerIdle is how long an answer nobody reads stays open.
	unreadAnswerIdle = 200 * time.Millisecond
)

// sizedChat is one chat@3 endpoint over a stand-in model server on loopback.
type sizedChat struct {
	transport listen.FrameClient
	chat      *client.ChatV3
	provider  *inference.Provider
	leaf      *inference.Provider
	posts     atomic.Int32
	answer    atomic.Pointer[http.HandlerFunc]
	caller    listen.RequestCaller
	epoch     string
	// stored is the stand-in store of stored chat text, digest to the file
	// that holds it.
	stored sync.Map
	// storedReads counts the runtime's opens of stored text.
	storedReads atomic.Int32
}

func (s *sizedChat) answers(h http.HandlerFunc) { s.answer.Store(&h) }

func sendText(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	for len(text) > 0 {
		n := min(len(text), 64<<10)
		for n < len(text) && !utf8.RuneStart(text[n]) {
			n--
		}
		raw, _ := json.Marshal(text[:n])
		fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%s}}]}\n\n", raw)
		text = text[n:]
	}
	io.WriteString(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
}

// newSizedChat serves the application endpoint. With leaf, the model server
// is behind a native provider's own endpoint, as a model host's is.
func newSizedChat(t *testing.T, leaf bool, idle time.Duration) *sizedChat {
	t.Helper()
	if programProofUnavailable() {
		t.Skip("Program proof unavailable")
	}
	s := &sizedChat{}
	s.answers(func(w http.ResponseWriter, _ *http.Request) { sendText(w, "ok") })
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			io.WriteString(w, `{"data":[{"id":"m"}]}`)
			return
		}
		s.posts.Add(1)
		(*s.answer.Load())(w, r)
	}))
	t.Cleanup(up.Close)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	program := identity.CanonicalProgramPath(filepath.Clean(self))
	var peer atomic.Pointer[identity.Peer]
	open := func(host *router.Host, name string, leaf bool) (*inference.Provider, string) {
		p, err := inference.New(inference.Config{Router: router.New(host), ChatLogicalOwner: name, Idle: idle, OnError: func(err error) { t.Log(err) },
			LocalHTTP: func(context.Context, *router.Host) (*http.Client, error) { return up.Client(), nil },
			Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
				return nil, "unknown"
			},
			StoredText: func(_ context.Context, _ inference.Subject, digest string) (io.ReadCloser, inference.ContentOutcome) {
				s.storedReads.Add(1)
				path, ok := s.stored.Load(digest)
				if !ok {
					return nil, inference.ContentUnknown
				}
				f, err := os.Open(path.(string))
				if err != nil {
					return nil, inference.ContentUnavailable
				}
				return f, inference.ContentResolved
			},
			Decide: func(ctx context.Context, _ inference.Subject, _, _ string) (string, error) {
				if !leaf {
					peer.Store(inference.PeerFromContext(ctx))
				}
				return "permitted", nil
			}})
		if err != nil {
			t.Fatal(err)
		}
		endpoint := endpointFor(t)
		if leaf && runtime.GOOS == "windows" {
			endpoint += "-leaf"
		}
		var h *Host
		if leaf {
			h, err = listenDesignatedAt(endpoint, p, inference.ExecutionLocal, program)
		} else if h, err = ListenForPlacement(endpoint, p, inference.ExecutionLocal); err == nil {
			h.ApplicationChatV3 = true
		}
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); h.Serve(ctx) }()
		t.Cleanup(func() { cancel(); <-done; p.Close() })
		return p, endpoint
	}
	host := router.OpenAICompatible("stand-in", up.URL, "/v1", nil)
	if leaf {
		var endpoint string
		s.leaf, endpoint = open(host, "leaf", true)
		user, err := identity.Self()
		if err != nil {
			t.Fatal(err)
		}
		if host, err = router.NewNative("leaf", endpoint, listen.ServerExpectation{Principal: user, Program: program}, []string{"m"}, []string{router.ProfileChat}); err != nil {
			t.Fatal(err)
		}
	}
	var endpoint string
	s.provider, endpoint = open(host, "runtime", false)
	s.transport = listen.FrameClient{Endpoint: endpoint, Server: fixtureServer(endpoint)}
	s.chat = client.NewChatV3WithTransport(s.transport)
	window, err := s.chat.GetHistoryWindow(t.Context())
	if err != nil || window.Window == nil {
		t.Fatalf("history: %+v %v", window, err)
	}
	s.epoch = window.Window.HistoryEpoch
	if text, end := s.reply(t, s.start(t, "warm", "hi")); text != "ok" || end.Outcome != wire.ChatResultOutcomeCompleted {
		t.Fatalf("a small chat answered %q %+v", text, end)
	}
	s.caller = listen.CallerOf(peer.Load())
	return s
}

func (s *sizedChat) request(key string, texts ...string) wire.RequestV3 {
	r := wire.RequestV3{Identity: client.RequestIdentity{Key: key, HistoryEpoch: s.epoch}, Target: wire.ChatTarget{Model: "m"},
		Content: wire.ChatContent{Guarantees: []wire.ChatGuarantee{}}}
	for _, text := range texts {
		r.Content.Messages = append(r.Content.Messages, wire.ChatMessage{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: text}}})
	}
	return r
}

func (s *sizedChat) start(t *testing.T, key string, texts ...string) string {
	t.Helper()
	a, err := s.chat.Start(t.Context(), s.request(key, texts...))
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("start %s: %+v %v", key, a, err)
	}
	return a.Request
}

func (s *sizedChat) reply(t *testing.T, id string) (string, wire.ChatResult) {
	t.Helper()
	var text strings.Builder
	for cursor := int64(0); ; {
		page, err := s.chat.Observe(t.Context(), id, cursor, 256, 65536, 20000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observe: %+v %v", page, err)
		}
		for _, e := range page.Events {
			if e.Part != nil {
				text.WriteString(e.Part.Text)
			}
			if e.End != nil {
				return text.String(), *e.End
			}
		}
		cursor = page.Next
	}
}

// emptied waits until caller holds nothing in table.
func emptied(t *testing.T, table *listen.RequestTable, caller listen.RequestCaller) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		release, err := table.Take(caller, 128*mib)
		if err == nil {
			release()
			return
		}
		select {
		case <-tick.C:
		case <-t.Context().Done():
			t.Fatal("the request is still counted")
		}
	}
}

func longTexts(n, bytes int) []string {
	texts := make([]string, n)
	for i := range texts {
		head := fmt.Sprintf("%05d é\"\\\n", i)
		texts[i] = head + strings.Repeat("x", bytes/n-len(head))
	}
	return texts
}

// TestLargeChatArrivesWhole sends 4 MiB in 2,000 messages and reads a 4 MiB
// answer, over a server the runtime calls and over a native provider.
func TestLargeChatArrivesWhole(t *testing.T) {
	for _, leaf := range []bool{false, true} {
		t.Run(fmt.Sprintf("leaf=%v", leaf), func(t *testing.T) {
			s := newSizedChat(t, leaf, 0)
			texts, answer := longTexts(2000, 4*mib), strings.Repeat("answer é ", 4*mib/10+1)
			var got []string
			s.answers(func(w http.ResponseWriter, r *http.Request) {
				var body struct{ Messages []struct{ Content string } }
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				for _, m := range body.Messages {
					got = append(got, m.Content)
				}
				sendText(w, answer)
			})
			text, end := s.reply(t, s.start(t, "large", texts...))
			if end.Outcome != wire.ChatResultOutcomeCompleted || text != answer {
				t.Fatalf("an answer of %d bytes came back as %d: %+v", len(answer), len(text), end)
			}
			if len(got) != len(texts) {
				t.Fatalf("%d of %d messages arrived", len(got), len(texts))
			}
			for i := range texts {
				if got[i] != texts[i] {
					t.Fatalf("message %d changed", i)
				}
			}
			emptied(t, s.provider.Requests(), s.caller)
			if leaf {
				emptied(t, s.leaf.Requests(), s.caller)
			}
		})
	}
}

// TestLargeChatOverShareIsBusy fills the caller's share: the next large
// request reads busy with nothing sent, small chats continue, and the same
// request succeeds after the share is free.
func TestLargeChatOverShareIsBusy(t *testing.T) {
	s := newSizedChat(t, false, 0)
	release, err := s.provider.Requests().Take(s.caller, 126*mib)
	if err != nil {
		t.Fatal(err)
	}
	posts, texts := s.posts.Load(), longTexts(4, 4*mib)
	if _, err := s.chat.Start(t.Context(), s.request("busy", texts...)); !errors.Is(err, listen.ErrRequestBusy) {
		t.Fatalf("over the share: %v", err)
	}
	if s.posts.Load() != posts {
		t.Fatal("a refused request reached the host")
	}
	s.reply(t, s.start(t, "small", "hi"))
	release()
	if _, end := s.reply(t, s.start(t, "busy", texts...)); end.Outcome != wire.ChatResultOutcomeCompleted {
		t.Fatalf("after release: %+v", end)
	}
	emptied(t, s.provider.Requests(), s.caller)
}

// TestLargeChatHopRefusalIsBusy has the native provider refuse the runtime's
// onward request; the reply is retryable and nothing reached the host.
func TestLargeChatHopRefusalIsBusy(t *testing.T) {
	s := newSizedChat(t, true, 0)
	release, err := s.leaf.Requests().Take(s.caller, 126*mib)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	posts := s.posts.Load()
	_, end := s.reply(t, s.start(t, "hop", longTexts(4, 4*mib)...))
	if end.Outcome != wire.ChatResultOutcomeFailed || end.Cause != "busy:request_bytes" || end.RetryAfterMs == nil || s.posts.Load() != posts {
		t.Fatalf("a full hop ended %+v", end)
	}
}

// TestLargeChatCountEnds holds a request while its answer is open and ends
// the count after each way an operation ends.
func TestLargeChatCountEnds(t *testing.T) {
	for _, way := range []string{"answered", "host error", "cancelled", "caller left"} {
		t.Run(way, func(t *testing.T) {
			idle := time.Duration(0)
			if way == "caller left" {
				idle = unreadAnswerIdle
			}
			s := newSizedChat(t, false, idle)
			sent, open := make(chan struct{}), make(chan struct{})
			var once sync.Once
			finish := func() { once.Do(func() { close(open) }) }
			t.Cleanup(finish)
			s.answers(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				close(sent)
				select {
				case <-open:
				case <-r.Context().Done():
					return
				}
				if way == "host error" {
					http.Error(w, "broken", http.StatusInternalServerError)
					return
				}
				sendText(w, "ok")
			})
			id := s.start(t, "held", longTexts(4, 4*mib)...)
			<-sent
			if way != "caller left" {
				if _, err := s.provider.Requests().Take(s.caller, 126*mib); !errors.Is(err, listen.ErrRequestBusy) {
					t.Fatalf("an open operation's request is not counted: %v", err)
				}
			}
			switch way {
			case "cancelled":
				if _, err := s.chat.Cancel(t.Context(), id); err != nil {
					t.Fatal(err)
				}
			case "answered", "host error":
				finish()
				s.reply(t, id)
			}
			emptied(t, s.provider.Requests(), s.caller)
		})
	}
}

// TestLargeChatRetryFindsItsAdmission repeats a Start under its key.
func TestLargeChatRetryFindsItsAdmission(t *testing.T) {
	s := newSizedChat(t, false, 0)
	texts := longTexts(4, 4*mib)
	first := s.start(t, "key", texts...)
	s.reply(t, first)
	posts := s.posts.Load()
	if again := s.start(t, "key", texts...); again != first || s.posts.Load() != posts {
		t.Fatalf("a repeated Start ran again: %s after %s", again, first)
	}
	texts[3] += "!"
	a, err := s.chat.Start(t.Context(), s.request("key", texts...))
	if err != nil || a.Outcome != wire.ChatStartOutcomeConflict {
		t.Fatalf("another body under the key: %+v %v", a, err)
	}
	emptied(t, s.provider.Requests(), s.caller)
}
