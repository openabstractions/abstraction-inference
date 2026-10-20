package service

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/client"
)

// The callers of TestLargestChatMemory run in their own processes, so the
// memory it measures is the endpoint's.
const (
	memoryEndpoint = "OA_TEST_MEMORY_ENDPOINT"
	memoryCaller   = "OA_TEST_MEMORY_CALLER"
	memoryHeld     = "every chat is held"
	memoryStarted  = "every chat is started"
	answerNow      = "answer now"
)

type frameCapture struct{ frame []byte }

func (c *frameCapture) ExchangeFrame(frame []byte) ([]byte, error) {
	c.frame = bytes.Clone(frame)
	return nil, errors.New("captured")
}

func spelled(t *testing.T, request wire.RequestV3) []byte {
	t.Helper()
	capture := &frameCapture{}
	//unchecked: the capture refuses every frame it keeps
	wire.NewChatV3Client(capture).Start(request)
	return capture.frame
}

// tinyParts is a 64 MiB frame of the smallest legal parts.
func tinyParts(t *testing.T, s *sizedChat, indented bool) []byte {
	var compact bytes.Buffer
	if err := json.Compact(&compact, spelled(t, s.request("tiny", "@@"))); err != nil {
		t.Fatal(err)
	}
	one := `{"role":"user","parts":[{"kind":"text","text":"@@"}]}`
	if !bytes.Contains(compact.Bytes(), []byte(one)) {
		t.Fatalf("the frame is spelled %s", compact.Bytes())
	}
	message := `{"role":"user","parts":[` + strings.TrimSuffix(strings.Repeat(`{"kind":"text"},`, inference.MaxMessageParts), ",") + `]}`
	spell := func(messages int) []byte {
		frame := bytes.Replace(compact.Bytes(), []byte(one), []byte(strings.TrimSuffix(strings.Repeat(message+",", messages), ",")), 1)
		if !indented {
			return frame
		}
		var spaced bytes.Buffer
		if err := json.Indent(&spaced, frame, "", "  "); err != nil {
			t.Fatal(err)
		}
		return spaced.Bytes()
	}
	first, second := len(spell(1)), len(spell(2))
	return spell((64*mib - first) / (second - first))
}

// smallParts is a chat of many parts that weighs just under weight.
func smallParts(t *testing.T, s *sizedChat, key string, weight int64) wire.RequestV3 {
	parts := func(n int) wire.RequestV3 {
		r := s.request(key)
		for ; n > 0; n -= inference.MaxMessageParts {
			m := wire.ChatMessage{Role: wire.RoleUser}
			for range min(n, inference.MaxMessageParts) {
				m.Parts = append(m.Parts, wire.ChatInputPart{Kind: wire.PartKindText, Text: "x"})
			}
			r.Content.Messages = append(r.Content.Messages, m)
		}
		return r
	}
	const sample = inference.MaxMessageParts
	each := (inference.RequestWeight(spelled(t, parts(2*sample))) - inference.RequestWeight(spelled(t, parts(sample)))) / sample
	r := parts(int(weight / (each + 1)))
	if got := inference.RequestWeight(spelled(t, r)); got > weight || got < weight-weight/50 {
		t.Fatalf("a chat for %d weighs %d", weight, got)
	}
	return r
}

// tinyMembers is a JSON object of the smallest distinct members, which
// travels as one string of n bytes: its quotes take an escape each.
func tinyMembers(n int) string {
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; b.Len()+2*i < n-32; i++ {
		fmt.Fprintf(&b, `"%x":0,`, i)
	}
	return strings.TrimSuffix(b.String(), ",") + "}"
}

// TestLargestChatCaller is one program that calls the endpoint under test.
func TestLargestChatCaller(t *testing.T) {
	endpoint := os.Getenv(memoryEndpoint)
	if endpoint == "" {
		t.Skip("run by TestLargestChatMemory")
	}
	s := &sizedChat{transport: listen.FrameClient{Endpoint: endpoint}}
	s.chat = client.NewChatV3WithTransport(s.transport)
	window, err := s.chat.GetHistoryWindow(t.Context())
	if err != nil || window.Window == nil {
		t.Fatalf("history: %+v %v", window, err)
	}
	s.epoch = window.Window.HistoryEpoch
	var chats []wire.RequestV3
	switch os.Getenv(memoryCaller) {
	case "tiny parts":
		for _, indented := range []bool{true, false} {
			if reply, err := s.transport.ExchangeFrame(tinyParts(t, s, indented)); !errors.Is(err, listen.ErrFrameTooLarge) {
				t.Errorf("indented=%v: %.200s %v", indented, reply, err)
			}
		}
		return
	case "another program":
		texts := longTexts(2000, 4*mib)
		texts[0] = answerNow
		if text, end := s.reply(t, s.start(t, "other", texts...)); text != "ok" || end.Outcome != wire.ChatResultOutcomeCompleted {
			t.Fatalf("answered %q %+v", text, end)
		}
		return
	case "text":
		for i := range 2 {
			chats = append(chats, s.request(fmt.Sprint("text", i), longTexts(4, 60*mib)...))
		}
	case "nested schemas":
		for i := range 2 {
			r := s.request(fmt.Sprint("nested", i), "hello")
			r.Content.Tools = []wire.ChatTool{{Name: "t", Parameters: tinyMembers(59 * mib)}}
			chats = append(chats, r)
		}
	case "small parts":
		for i := range 8 {
			chats = append(chats, smallParts(t, s, fmt.Sprint("parts", i), 15*mib))
		}
	}
	var ids []string
	for i, chat := range chats {
		a, err := s.chat.Start(t.Context(), chat)
		if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
			t.Fatalf("chat %d: %+v %v", i, a, err)
		}
		ids = append(ids, a.Request)
	}
	// The chat over the share goes once the host holds every chat.
	fmt.Println(memoryStarted)
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		t.Fatalf("waiting for the host: %v", err)
	}
	if _, err := s.chat.Start(t.Context(), s.request("over", longTexts(4, 12*mib)...)); !errors.Is(err, listen.ErrRequestBusy) {
		t.Fatalf("over the share: %v", err)
	}
	fmt.Println(memoryHeld)
	for _, id := range ids {
		if _, end := s.reply(t, id); end.Outcome != wire.ChatResultOutcomeCompleted {
			t.Errorf("ended %+v", end)
		}
	}
}

// TestLargestChatMemory measures the endpoint's live heap above its baseline
// while other programs send it the largest chats it counts. Each sample
// collects first, so garbage not yet collected is not counted.
func TestLargestChatMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("sends hundreds of MiB")
	}
	if raceBuild {
		t.Skip("the race detector's shadow memory and pace change the peak this test measures")
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "other-"+filepath.Base(self))
	if err := os.WriteFile(other, raw, 0o755); err != nil {
		t.Fatal(err)
	}
	raw = nil
	for _, c := range []struct {
		caller string
		posts  int32
		most   uint64
	}{{"tiny parts", 0, 192}, {"text", 2, 768}, {"nested schemas", 2, 768}, {"small parts", 8, 768}} {
		t.Run(c.caller, func(t *testing.T) {
			s := newSizedChat(t, false, 0)
			if strings.HasPrefix(s.transport.Endpoint, "xpc:") {
				t.Skip("another process cannot name the fixture")
			}
			open := make(chan struct{})
			arrived := make(chan struct{}, 64)
			s.answers(func(w http.ResponseWriter, r *http.Request) {
				body := bufio.NewReader(r.Body)
				//unchecked: a short body is all there is to look at
				head, _ := body.Peek(1024)
				now := bytes.Contains(head, []byte(answerNow))
				if !now {
					arrived <- struct{}{}
				}
				io.Copy(io.Discard, body)
				if !now {
					select {
					case <-open:
					case <-r.Context().Done():
						return
					}
				}
				sendText(w, "ok")
			})
			var held io.WriteCloser
			run := func(program, caller string) (*exec.Cmd, *bufio.Reader, *bytes.Buffer) {
				cmd := exec.CommandContext(t.Context(), program, "-test.run=^TestLargestChatCaller$")
				cmd.Env = append(os.Environ(), memoryEndpoint+"="+s.transport.Endpoint, memoryCaller+"="+caller)
				var said bytes.Buffer
				cmd.Stderr = &said
				out, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				if held, err = cmd.StdinPipe(); err != nil {
					t.Fatal(err)
				}
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				return cmd, bufio.NewReader(io.TeeReader(out, &said)), &said
			}
			finish := func(cmd *exec.Cmd, out *bufio.Reader, said *bytes.Buffer) {
				t.Helper()
				io.Copy(io.Discard, out)
				if err := cmd.Wait(); err != nil {
					t.Errorf("%v\n%s", err, said)
				}
			}
			runtime.GC()
			var base runtime.MemStats
			runtime.ReadMemStats(&base)
			peak, stop, stopped := uint64(0), make(chan struct{}), make(chan struct{})
			go func() {
				defer close(stopped)
				var seen runtime.MemStats
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				for {
					runtime.GC()
					runtime.ReadMemStats(&seen)
					peak = max(peak, seen.HeapAlloc)
					select {
					case <-stop:
						return
					case <-tick.C:
					}
				}
			}()
			posts := s.posts.Load()
			cmd, out, said := run(self, c.caller)
			if c.posts > 0 {
				for {
					line, err := out.ReadString('\n')
					if strings.TrimSpace(line) == memoryStarted {
						for range c.posts {
							select {
							case <-arrived:
							case <-t.Context().Done():
								t.Fatal("the host never held every chat")
							}
						}
						if _, err := io.WriteString(held, "go\n"); err != nil {
							t.Fatal(err)
						}
					}
					if strings.TrimSpace(line) == memoryHeld {
						finish(run(other, "another program"))
						c.posts++
						break
					}
					if err != nil {
						break
					}
				}
			}
			close(open)
			finish(cmd, out, said)
			emptied(t, s.provider.Requests(), s.caller)
			close(stop)
			<-stopped
			if got := s.posts.Load() - posts; got != c.posts {
				t.Errorf("%d chats reached the host, want %d\n%s", got, c.posts, said)
			}
			used := (peak - base.HeapAlloc) / mib
			t.Logf("MEMORY %s: live peak %d MiB above %d MiB", c.caller, used, base.HeapAlloc/mib)
			if used > c.most {
				t.Errorf("peak %d MiB above the baseline, at most %d", used, c.most)
			}
		})
	}
}
