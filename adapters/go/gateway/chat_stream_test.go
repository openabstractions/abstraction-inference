package gateway

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
)

// stagedWindow is a vision window whose chats store their inputs as the
// body arrives, in content.
func stagedWindow(t *testing.T, content *memContent) *fixture {
	t.Helper()
	const program = "/apps/vision-client"
	subject := inference.Subject{Account: account(t), Program: program}
	f := setupWith(t, fixtureOptions{bind: func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil }, content: content, stage: true})
	f.grant("oalk-fields", program, true)
	return f
}

// largeChat is 20 MiB of text in 2,000 messages, four distinct 2 MiB
// pictures as data URLs, and one message of 30 MiB.
func largeChat() []any {
	const textBytes, pictures, pictureBytes = 20 << 20, 4, 2 << 20
	var messages []any
	for i := range 2000 {
		head := fmt.Sprintf("%05d ", i)
		messages = append(messages, map[string]any{"role": "user", "content": head + strings.Repeat("x", textBytes/2000-len(head))})
	}
	for i := range pictures {
		png := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{byte(i + 1)}, pictureBytes-8)...)
		url := "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)
		messages = append(messages, map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "picture"},
			map[string]any{"type": "image_url", "image_url": map[string]any{"url": url}}}})
	}
	return append(messages, map[string]any{"role": "user", "content": strings.Repeat("y", 30<<20)})
}

// peakToHost is the most heap in use above base from the post until the
// model server receives the request, in MiB, with the collector kept close.
func peakToHost(t *testing.T, f *fixture, body []byte) (uint64, int, map[string]any) {
	t.Helper()
	// The garbage the collector leaves stays within 1% of the live heap.
	defer debug.SetGCPercent(debug.SetGCPercent(1))
	var at atomic.Bool
	served := f.up.server.Config.Handler
	f.up.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		at.Store(true)
		served.ServeHTTP(w, r)
	})
	defer func() { f.up.server.Config.Handler = served }()
	var base, seen runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&base)
	peak := base.HeapInuse
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for !at.Load() {
			runtime.ReadMemStats(&seen)
			peak = max(peak, seen.HeapInuse)
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}()
	code, _, out := postSized(t, f, "/v1/chat/completions", bytes.NewReader(body))
	close(done)
	<-stopped
	return (peak - base.HeapInuse) >> 20, code, out
}

// B6: a 58 MiB chat with four pictures and one
// 30 MiB message reaches the model server whole, and the window holds a few
// frames of it on the way, as for a small chat. Every stored input is given
// back when the request ends.
func TestAStagedChatHoldsAFewFrames(t *testing.T) {
	content := &memContent{dir: t.TempDir()}
	f := stagedWindow(t, content)
	small, _ := json.Marshal(map[string]any{"model": model, "messages": []any{map[string]any{"role": "user", "content": "hi"}}})
	smallPeak, code, out := peakToHost(t, f, small)
	if code != http.StatusOK {
		t.Fatalf("small: %d %.300v", code, out)
	}
	if asked := content.asked(); len(asked) != 0 {
		t.Fatalf("a small chat asked the store for %q", asked)
	}
	messages := largeChat()
	body, _ := json.Marshal(map[string]any{"model": model, "messages": messages})
	ends := []any{messages[0], messages[1999], messages[len(messages)-1]}
	count := len(messages)
	messages = nil
	peak, code, out := peakToHost(t, f, body)
	t.Logf("peak to the host: %d MiB for %d MiB, %d MiB for a small chat", peak, len(body)>>20, smallPeak)
	if code != http.StatusOK {
		t.Fatalf("status %d: %.300v", code, out)
	}
	sent := sentUpstream(t, f)["messages"].([]any)
	if len(sent) != count {
		t.Fatalf("%d of %d messages arrived", len(sent), count)
	}
	for n, i := range []int{0, 1999, count - 1} {
		if sent[i].(map[string]any)["content"] != ends[n].(map[string]any)["content"] {
			t.Fatalf("message %d changed", i)
		}
	}
	if images := upstreamImages(t, f); len(images) != 4 {
		t.Fatalf("%d pictures arrived", len(images))
	}
	if limit := smallPeak + uncountedWeight>>20; peak > limit {
		t.Errorf("the window held %d MiB on the way to the host, at most %d", peak, limit)
	}
	if n := content.held(); n != 0 {
		t.Errorf("%d stored inputs are still held after the request", n)
	}
}

// A small chat travels inline: a program the store refuses chat text to is
// asked nothing and served.
func TestASmallStagedChatStoresNothing(t *testing.T) {
	content := &memContent{refuseProfile: inputText}
	f := stagedWindow(t, content)
	code, out := postChat(t, f, hiBody+"}")
	if !served(code, out) {
		t.Fatalf("status %d body %v", code, out)
	}
	if asked := content.asked(); len(asked) != 0 {
		t.Fatalf("the store was asked for %q", asked)
	}
}

// longChat is n messages of 1 KiB each, past one frame together.
func longChat(n int) []any {
	var messages []any
	for i := range n {
		messages = append(messages, map[string]any{"role": "user", "content": fmt.Sprintf("%05d %s", i, strings.Repeat("z", 1018))})
	}
	return messages
}

// A body that names its model after its messages is read the same way: the
// lists are stored as they close and the model routes at the end. A program
// without the right to the model gets today's answer, and what was stored is
// given back.
func TestAModelAfterItsMessages(t *testing.T) {
	content := &memContent{}
	f := stagedWindow(t, content)
	messages := longChat(3000)
	raw, _ := json.Marshal(messages)
	body := `{"messages":` + string(raw) + `,"model":"` + model + `"}`
	code, _, out := postSized(t, f, "/v1/chat/completions", strings.NewReader(body))
	if code != http.StatusOK {
		t.Fatalf("status %d: %.300v", code, out)
	}
	if sent := sentUpstream(t, f)["messages"].([]any); len(sent) != len(messages) {
		t.Fatalf("%d of %d messages arrived", len(sent), len(messages))
	}
	if !slices.Contains(content.asked(), inputText) {
		t.Fatal("the lists were not stored")
	}
	chats := f.up.chats.Load()
	f.mu.Lock()
	f.allowed = map[string]bool{}
	f.mu.Unlock()
	code, _, out = postSized(t, f, "/v1/chat/completions", strings.NewReader(body))
	if code != http.StatusForbidden {
		t.Fatalf("a program without the model: %d %.300v", code, out)
	}
	if f.up.chats.Load() != chats {
		t.Error("a refused chat reached the model server")
	}
	if n := content.held(); n != 0 {
		t.Errorf("%d stored inputs are still held", n)
	}
}

// A client that leaves after 20 MiB of a 40 MiB body leaves nothing held.
func TestAClientThatLeavesMidBodyHoldsNothing(t *testing.T) {
	content := &memContent{dir: t.TempDir()}
	f := stagedWindow(t, content)
	conn := openBody(t, f, 40<<20)
	w := bufio.NewWriter(conn)
	fmt.Fprintf(w, `{"model":%q,"messages":[`, model)
	for i, m := range longChat(20 << 10) {
		if i > 0 {
			w.WriteByte(',')
		}
		raw, _ := json.Marshal(m)
		w.Write(raw)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	for content.held() == 0 {
		if t.Context().Err() != nil {
			t.Fatal("nothing was stored")
		}
		runtime.Gosched()
	}
	conn.Close()
	for content.held() != 0 {
		if t.Context().Err() != nil {
			t.Fatalf("%d stored inputs are still held after the client left", content.held())
		}
		runtime.Gosched()
	}
}

// A body that stops arriving is answered 408 and holds nothing.
func TestAStalledStagedBody(t *testing.T) {
	content := &memContent{}
	f := stagedWindow(t, content)
	f.window.bodyPace = 300 * time.Millisecond
	conn := openBody(t, f, 8<<20)
	raw, _ := json.Marshal(longChat(3000))
	fmt.Fprintf(conn, `{"model":%q,"messages":%s`, model, raw[:len(raw)-1])
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	//unchecked: the status is what the test reads
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("a stalled body: %s", resp.Status)
	}
	if n := content.held(); n != 0 {
		t.Errorf("%d stored inputs are still held", n)
	}
}

// answerOf is a route's answer to body: status, error code and message.
func answerOf(t *testing.T, f *fixture, path, body string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, f.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer oalk-fields")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out struct {
		Error any `json:"error"`
	}
	//unchecked: a body that is no JSON object reads as no error
	json.Unmarshal(raw, &out)
	if resp.StatusCode == http.StatusOK {
		return "200"
	}
	// The whole read named its bound, which reading as the body arrives
	// does not have.
	return strings.Replace(fmt.Sprintf("%d %v", resp.StatusCode, out.Error), " within 32 MiB", "", 1)
}

// The same odd bodies get the same answers whether the window reads a body
// whole or as it arrives: the whole read is the window's parser before B6.
func TestStagedBodiesAnswerAsWholeOnes(t *testing.T) {
	whole := visionWindow(t, nil, &memContent{})
	staged := stagedWindow(t, &memContent{})
	m := `{"role":"user","content":"hi"}`
	long := strings.TrimSuffix(strings.Repeat(`{"role":"user","content":"`+strings.Repeat("q", 1000)+`"},`, 3000), ",")
	for _, body := range []string{
		`{"model":"` + model + `","messages":[` + m + `]}`,
		`{"model":"` + model + `","messages":[{"role":"robot","content":"x"}],"messages":[` + m + `]}`,
		`{"model":"` + model + `","messages":[` + m + `],"messages":[{"role":"robot","content":"x"}]}`,
		`{"model":"` + model + `","messages":[` + m + `]} trailing`,
		"\xef\xbb\xbf" + `{"model":"` + model + `","messages":[` + m + `]}`,
		`{"model":"` + model + `","messages":[{"role":"user","content":"a` + "\xff\xfe" + `b"}]}`,
		`{"model":"` + model + `","messages":[` + strings.Repeat("[", 20000) + `]}`,
		`{"model":"` + model + `","messages":[{"role":"robot","content":"x"},` + long + `],"bogus":1}`,
		`{"model":"` + model + `","messages":[{"role":"robot","content":"x"},` + long + `],"n":2}`,
		`{"model":"` + model + `","messages":[{"role":"robot","content":"x"},` + long + `,{"role":7}]}`,
		`{"model":"` + model + `","messages":[{"role":"robot","content":"x"},` + long + `,`,
		`{"model":"` + model + `","messages":[` + long + `,{"role":"user","content":[{"type":"image_url","image_url":"https://example.invalid/a.png"}]}]}`,
		`{"model":"` + model + `","messages":[` + long + `,{"role":"user","content":[{"type":"image_url","image_url":"data:image/png;base64,!!!"}]}]}`,
		`{"model":"` + model + `","messages":[` + long + `,{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + onePixelPNG + `","detail":"low"}}]}]}`,
		`{"model":7,"messages":[` + long + `]}`,
		`[` + m + `]`,
		``,
		// Names match the request's fields as encoding/json matches
		// them: folded case, and the last of a repeated name wins.
		`{"model":"` + model + `","Messages":[` + m + `]}`,
		`{"model":"` + model + `","MESSAGES":[` + long + `]}`,
		`{"model":"` + model + `","meſſages":[` + m + `]}`,
		`{"model":"` + model + `","messages":[` + m + `],"messages":"x"}`,
		`{"model":"` + model + `","messages":[` + long + `],"messages":null}`,
		`{"model":"` + model + `","messages":[` + long + `],"Messages":{}}`,
		`{"model":"` + model + `","messages":"x","messages":[` + m + `]}`,
		`{"model":"` + model + `","messages":[{"role":7}],"messages":[` + m + `]}`,
		`{"model":"other","Model":"` + model + `","messages":[` + m + `]}`,
		`{"model":"` + model + `","Model":"other","messages":[` + m + `]}`,
		`{"model":"` + model + `","messages":[` + m + `],"MODEL":null}`,
		`{"model":"` + model + `","messages":[` + long + `],"model":"other"}`,
		`{"model":"` + model + `","n":1,"N":"two","messages":[` + m + `]}`,
		`{"model":"` + model + `","stream":false,"Stream":true,"stream":false,"messages":[` + m + `]}`,
		millionFields(),
	} {
		want, got := answerOf(t, whole, "/v1/chat/completions", body), answerOf(t, staged, "/v1/chat/completions", body)
		if got != want {
			t.Errorf("%.80q:\n read whole:    %.300s\n read arriving: %.300s", body, want, got)
		}
	}
}

// A picture the store refuses to stage answers forbidden with the store's
// reason, and nothing reaches the model server.
func TestARefusedStagedPictureNamesItsReason(t *testing.T) {
	const why = "content:write:forbidden (this program holds no grant on input:image)"
	content := &memContent{refuseProfile: inputPicture, refuseReason: why}
	f := stagedWindow(t, content)
	chats := f.up.chats.Load()
	body := `{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"text","text":"what is this?"},` +
		`{"type":"image_url","image_url":{"url":"data:image/png;base64,` + onePixelPNG + `"}}]}]}`
	if got := answerOf(t, f, "/v1/chat/completions", body); !strings.HasPrefix(got, "403 ") || !strings.Contains(got, why) {
		t.Fatalf("a refused picture: %s", got)
	}
	if f.up.chats.Load() != chats {
		t.Error("a refused chat reached the model server")
	}
}

// OPEN: tools past one
// frame travelled inline before B6, and a staged body answers them as an
// overflow. An agent with many MCP servers sends such lists.
func TestThreeMiBOfToolsTravel(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	var tools []any
	for i := range 3000 {
		tools = append(tools, map[string]any{"type": "function", "function": map[string]any{
			"name": fmt.Sprintf("tool_%04d", i), "description": strings.Repeat("d", 1000), "parameters": map[string]any{"type": "object"}}})
	}
	body, _ := json.Marshal(map[string]any{"model": model, "tools": tools, "messages": []any{map[string]any{"role": "user", "content": "hi"}}})
	if got := answerOf(t, f, "/v1/chat/completions", string(body)); got != "200" {
		t.Fatalf("3 MiB of tools: %s", got)
	}
}

// millionFields is a chat with a million small top fields.
func millionFields() string {
	var b strings.Builder
	b.WriteString(`{"model":"` + model + `","messages":[{"role":"user","content":"hi"}]`)
	for i := range 1000000 {
		fmt.Fprintf(&b, `,"k%07d":1`, i)
	}
	b.WriteString("}")
	return b.String()
}

// Bodies made of repeated and mixed-case names in any order get the answers
// a whole read gives them.
func TestRepeatedAndFoldedNamesAnswerAsWholeOnes(t *testing.T) {
	whole := visionWindow(t, nil, &memContent{})
	staged := stagedWindow(t, &memContent{})
	keys := []string{"messages", "Messages", "MESSAGES", "me\u017f\u017fages", "model", "Model", "MODEL", "n", "N", "stream", "tools", "bogus"}
	m := `{"role":"user","content":"hi"}`
	values := []string{`[` + m + `]`, `[{"role":7}]`, `[{"role":"robot","content":"x"}]`, `"` + model + `"`, `"other"`, `null`, `7`, `true`, `{}`, `"x"`, `[]`}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 400 {
		var b strings.Builder
		b.WriteByte('{')
		for i := range 1 + rng.IntN(5) {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `"%s":%s`, keys[rng.IntN(len(keys))], values[rng.IntN(len(values))])
		}
		b.WriteByte('}')
		body := b.String()
		want, got := answerOf(t, whole, "/v1/chat/completions", body), answerOf(t, staged, "/v1/chat/completions", body)
		if got != want {
			t.Errorf("%s:\n read whole:    %.300s\n read arriving: %.300s", body, want, got)
		}
	}
}

// endlessBody posts prefix and then fill, up to endlessBytes, and reads the
// answer. It reports what it wrote before the window answered and closed.
// A window that keeps its bounds answers long before endlessBytes, and one
// that does not fails the test with its heap a few hundred MiB high.
func endlessBody(t *testing.T, f *fixture, prefix string, fill byte) (*http.Response, int64) {
	t.Helper()
	return endlessUnits(t, f, "/v1/chat/completions", prefix, bytes.Repeat([]byte{fill}, 64<<10))
}

// endlessUnits is endlessBody repeating chunk.
func endlessUnits(t *testing.T, f *fixture, path, prefix string, chunk []byte) (*http.Response, int64) {
	t.Helper()
	conn := openBodyAt(t, f, path, 1<<40)
	var written atomic.Int64
	go func() {
		n, err := io.WriteString(conn, prefix)
		written.Add(int64(n))
		for err == nil && written.Load() < endlessBytes {
			n, err = conn.Write(chunk)
			written.Add(int64(n))
		}
	}()
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	//unchecked: the status is what the test reads
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp, written.Load()
}

// endlessBytes is where an endless body stops.
const endlessBytes = 256 << 20

// A key or a number without end is answered as a chat too long to travel,
// once it passes one frame, and the connection closes.
func TestAKeyOrANumberWithoutEnd(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	for name, body := range map[string]struct {
		prefix string
		fill   byte
	}{
		"top key":     {`{"`, 'k'},
		"message key": {`{"model":"` + model + `","messages":[{"`, 'k'},
		"number":      {`{"model":"` + model + `","n":1`, '0'},
		"in a list":   {`{"model":"` + model + `","messages":[{"role":"user","content":"hi","x":[1`, '0'},
	} {
		resp, written := endlessBody(t, f, body.prefix, body.fill)
		if resp.StatusCode != http.StatusBadRequest || !resp.Close {
			t.Errorf("%s: %s, close %v", name, resp.Status, resp.Close)
		}
		if written > chatDrainBytes {
			t.Errorf("%s: the window read %d MiB", name, written>>20)
		}
	}
}

// A body that breaks off inside a long text or a picture leaves no stage
// open and no file behind, a hundred times over.
func TestABodyBrokenOffInsideAStagedString(t *testing.T) {
	content := &memContent{dir: t.TempDir()}
	f := stagedWindow(t, content)
	png := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{7}, 2<<20)...)
	for name, prefix := range map[string]string{
		"text":    `{"model":"` + model + `","messages":[{"role":"user","content":"` + strings.Repeat("y", 2<<20),
		"picture": `{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + base64.StdEncoding.EncodeToString(png),
	} {
		for range 100 {
			conn := openBody(t, f, len(prefix)+1<<20)
			if _, err := io.WriteString(conn, prefix); err != nil {
				t.Fatal(err)
			}
			for content.openStages() == 0 {
				if t.Context().Err() != nil {
					t.Fatalf("%s: nothing was staged", name)
				}
				runtime.Gosched()
			}
			conn.Close()
			for content.openStages() != 0 {
				if t.Context().Err() != nil {
					t.Fatalf("%s: %d stages are still open after the client left", name, content.openStages())
				}
				runtime.Gosched()
			}
		}
		if loose := content.loose(); len(loose) != 0 {
			t.Fatalf("%s: %d files were left behind: %.5q", name, len(loose), loose)
		}
	}
}

// A messages body whose system and model come after its messages reaches
// the model server whole: the system goes in front, the lists were stored
// as they closed, and a picture and a long message were stored while read.
func TestAStagedMessagesChatTravels(t *testing.T) {
	content := &memContent{dir: t.TempDir()}
	f := stagedWindow(t, content)
	messages := longChat(3000)
	png := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{9}, 2<<20)...)
	messages = append(messages,
		map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "picture"},
			map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(png)}}}},
		map[string]any{"role": "user", "content": strings.Repeat("y", 3<<20)})
	raw, _ := json.Marshal(messages)
	body := `{"messages":` + string(raw) + `,"system":"be brief","max_tokens":64,"model":"` + model + `"}`
	code, _, out := postSized(t, f, "/v1/messages", strings.NewReader(body))
	if code != http.StatusOK {
		t.Fatalf("status %d: %.300v", code, out)
	}
	sent := sentUpstream(t, f)["messages"].([]any)
	if len(sent) != len(messages)+1 || sent[0].(map[string]any)["content"] != "be brief" {
		t.Fatalf("%d of %d messages arrived, the first %.80v", len(sent), len(messages)+1, sent[0])
	}
	if last := sent[len(sent)-1].(map[string]any)["content"]; last != messages[len(messages)-1].(map[string]any)["content"] {
		t.Fatal("the long message changed")
	}
	if images := upstreamImages(t, f); len(images) != 1 {
		t.Fatalf("%d pictures arrived", len(images))
	}
	if !slices.Contains(content.asked(), inputText) || !slices.Contains(content.asked(), inputPicture) {
		t.Fatalf("the store was asked for %q", content.asked())
	}
	if n := content.held(); n != 0 {
		t.Errorf("%d stored inputs are still held after the request", n)
	}
}

// Cache markers name messages in travel order, which is the body's own:
// a marker on a listed message and one on the newest get the answers a whole
// read gives them.
func TestStagedCacheMarkersAnswerAsWholeOnes(t *testing.T) {
	whole := visionWindow(t, nil, &memContent{})
	staged := stagedWindow(t, &memContent{})
	const marker = `{"type":"ephemeral"}`
	raw, _ := json.Marshal(longChat(3000))
	for _, body := range []string{
		`{"model":"` + model + `","max_tokens":8,"system":[{"type":"text","text":"s","cache_control":` + marker + `}],"messages":[{"role":"user","content":[{"type":"text","text":"first","cache_control":` + marker + `}]},` + string(raw[1:]) + `}`,
		`{"model":"` + model + `","max_tokens":8,"messages":[` + string(raw[1:len(raw)-1]) + `,{"role":"user","content":[{"type":"text","text":"last","cache_control":` + marker + `}]}]}`,
	} {
		want, got := answerOf(t, whole, "/v1/messages", body), answerOf(t, staged, "/v1/messages", body)
		if got != want {
			t.Errorf("%.80q:\n read whole:    %.300s\n read arriving: %.300s", body, want, got)
		}
	}
}

// Messages bodies get the answers a whole read gives them.
func TestStagedMessagesBodiesAnswerAsWholeOnes(t *testing.T) {
	whole := visionWindow(t, nil, &memContent{})
	staged := stagedWindow(t, &memContent{})
	head := `{"model":"` + model + `","max_tokens":8,`
	m := `{"role":"user","content":"hi"}`
	long := strings.TrimSuffix(strings.Repeat(`{"role":"user","content":"`+strings.Repeat("q", 1000)+`"},`, 3000), ",")
	pic := func(source string) string {
		return `{"role":"user","content":[{"type":"image","source":` + source + `}]}`
	}
	for _, body := range []string{
		head + `"messages":[` + m + `]}`,
		head + `"messages":[` + long + `],"system":"s"}`,
		head + `"messages":[` + long + `],"system":[{"type":"image"}]}`,
		head + `"system":7,"messages":[` + long + `]}`,
		head + `"messages":[{"role":"robot","content":"x"},` + long + `]}`,
		head + `"messages":[` + long + `,{"role":"user","content":[{"type":"document"}]}]}`,
		head + `"messages":[` + long + `,{"role":"user","content":7}]}`,
		head + `"messages":[` + long + `,` + pic(`{"type":"url","url":"https://example.invalid/a.png"}`) + `]}`,
		head + `"messages":[` + long + `,` + pic(`{"type":"base64","media_type":"image/png","data":"!!!"}`) + `]}`,
		head + `"messages":[` + long + `,` + pic(`{"type":"base64","media_type":"image/png","data":"`+base64.StdEncoding.EncodeToString([]byte("plain text"))+`"}`) + `]}`,
		head + `"messages":[` + long + `,` + pic(`{"type":"base64","media_type":"image/png","data":"`+onePixelPNG+`"}`) + `]}`,
		head + `"messages":[` + long + `,{"role":"assistant","content":[{"type":"image","source":{"type":"base64","data":"` + onePixelPNG + `"}}]}]}`,
		head + `"messages":[` + long + `,{"role":"user","content":[{"type":"thinking","thinking":"t","signature":"s"}]}]}`,
		head + `"messages":[` + long + `,{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":[{"type":"image"}]}]}]}`,
		head + `"messages":[` + long + `],"tool_choice":{"type":"sometimes"}}`,
		head + `"messages":[` + long + `],"bogus":1}`,
		head + `"messages":[` + long + `,`,
		head + `"Messages":[` + m + `],"SYSTEM":"s"}`,
		head + `"messages":[` + m + `],"messages":null}`,
		`[` + m + `]`,
		// A PDF that Claude Code sends as a document block.
		head + `"messages":[` + long + `,{"role":"user","content":[{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"` +
			base64.StdEncoding.EncodeToString([]byte("%PDF-1.4\n"+strings.Repeat("p", 4000))) + `"}}]}]}`,
		// Names in any case, a text past one frame among them.
		head + `"messages":[{"Role":"user","Content":"` + strings.Repeat("c", 2<<20) + `"}]}`,
		head + `"messages":[{"role":"user","CONTENT":[{"TYPE":"image","Source":{"type":"base64","media_type":"image/png","Data":"` + onePixelPNG + `"}}]},` + long + `]}`,
	} {
		want, got := answerOf(t, whole, "/v1/messages", body), answerOf(t, staged, "/v1/messages", body)
		if got != want {
			t.Errorf("%.80q:\n read whole:    %.300s\n read arriving: %.300s", body, want, got)
		}
	}
}

// An /api/chat body and an /api/generate body read as they arrive reach the
// model server whole, with their pictures and long texts stored while read.
func TestStagedOllamaBodiesTravel(t *testing.T) {
	content := &memContent{dir: t.TempDir()}
	f := stagedWindow(t, content)
	png := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{5}, 2<<20)...)
	picture := base64.StdEncoding.EncodeToString(png)
	messages := longChat(3000)
	messages = append(messages,
		map[string]any{"role": "user", "content": "picture", "images": []string{picture}},
		map[string]any{"role": "user", "content": strings.Repeat("y", 3<<20)})
	raw, _ := json.Marshal(messages)
	body := `{"messages":` + string(raw) + `,"stream":false,"model":"` + model + `"}`
	code, _, out := postSized(t, f, "/api/chat", strings.NewReader(body))
	if code != http.StatusOK {
		t.Fatalf("chat: status %d: %.300v", code, out)
	}
	sent := sentUpstream(t, f)["messages"].([]any)
	if len(sent) != len(messages) || sent[len(sent)-1].(map[string]any)["content"] != messages[len(messages)-1].(map[string]any)["content"] {
		t.Fatalf("chat: %d of %d messages arrived", len(sent), len(messages))
	}
	if images := upstreamImages(t, f); len(images) != 1 {
		t.Fatalf("chat: %d pictures arrived", len(images))
	}
	prompt := strings.Repeat("p", 3<<20)
	body = `{"prompt":"` + prompt + `","images":["data:image/png;base64,` + picture + `"],"system":"be brief","stream":false,"model":"` + model + `"}`
	code, _, out = postSized(t, f, "/api/generate", strings.NewReader(body))
	if code != http.StatusOK {
		t.Fatalf("generate: status %d: %.300v", code, out)
	}
	sent = sentUpstream(t, f)["messages"].([]any)
	if len(sent) != 2 || sent[0].(map[string]any)["content"] != "be brief" {
		t.Fatalf("generate: %d messages arrived, the first %.80v", len(sent), sent[0])
	}
	if images := upstreamImages(t, f); len(images) != 1 {
		t.Fatalf("generate: %d pictures arrived", len(images))
	}
	if !slices.Contains(content.asked(), inputText) || !slices.Contains(content.asked(), inputPicture) {
		t.Fatalf("the store was asked for %q", content.asked())
	}
	if n := content.held(); n != 0 {
		t.Errorf("%d stored inputs are still held after the request", n)
	}
}

// Ollama bodies get the answers a whole read gives them.
func TestStagedOllamaBodiesAnswerAsWholeOnes(t *testing.T) {
	whole := visionWindow(t, nil, &memContent{})
	staged := stagedWindow(t, &memContent{})
	head := `{"model":"` + model + `","stream":false,`
	m := `{"role":"user","content":"hi"}`
	long := strings.TrimSuffix(strings.Repeat(`{"role":"user","content":"`+strings.Repeat("q", 1000)+`"},`, 3000), ",")
	text := base64.StdEncoding.EncodeToString([]byte("plain text"))
	for _, c := range []struct{ path, body string }{
		{"/api/chat", head + `"messages":[` + m + `]}`},
		{"/api/chat", head + `"messages":[{"role":"robot","content":"x"},` + long + `]}`},
		{"/api/chat", head + `"messages":[` + long + `,{"role":7}]}`},
		{"/api/chat", head + `"messages":[{"role":7},` + long + `],"messages":[` + m + `]}`},
		{"/api/chat", head + `"messages":[` + m + `],"messages":[{"role":7}]}`},
		{"/api/chat", head + `"Messages":[` + m + `]}`},
		{"/api/chat", head + `"messages":[` + long + `],"bogus":1}`},
		{"/api/chat", head + `"messages":[` + long + `],"options":{"num_ctx":"x"}}`},
		{"/api/chat", head + `"messages":[` + long + `,{"role":"tool","content":"r"}]}`},
		{"/api/chat", head + `"messages":[` + long + `,{"role":"assistant","content":"a","images":["` + onePixelPNG + `"]}]}`},
		{"/api/chat", head + `"messages":[` + long + `,{"role":"user","content":"p","images":["!!!"]}]}`},
		{"/api/chat", head + `"messages":[` + long + `,{"role":"user","content":"p","images":["` + text + `"]}]}`},
		{"/api/chat", head + `"messages":[` + long + `,{"role":"user","content":"p","images":["https://example.invalid/a.png"]}]}`},
		{"/api/chat", head + `"messages":[` + long + `,{"role":"user","content":"p","images":["data:image/png;base64,` + onePixelPNG + `"]}]}`},
		{"/api/chat", head + `"messages":[` + long + `,`},
		{"/api/chat", `{"messages":[` + long + `]}`},
		{"/api/chat", `[` + m + `]`},
		{"/api/generate", head + `"prompt":"` + strings.Repeat("g", 2<<20) + `","images":["!!!"]}`},
		{"/api/generate", head + `"prompt":"hi","images":["` + text + `"]}`},
		{"/api/generate", head + `"prompt":"hi","images":["` + onePixelPNG + `"],"suffix":"s"}`},
		{"/api/generate", head + `"prompt":7}`},
		{"/api/generate", head + `"prompt":"` + strings.Repeat("g", 2<<20) + `","system":"` + strings.Repeat("s", 2<<20) + `"}`},
	} {
		want, got := answerOf(t, whole, c.path, c.body), answerOf(t, staged, c.path, c.body)
		if got != want {
			t.Errorf("%s %.80q:\n read whole:    %.300s\n read arriving: %.300s", c.path, c.body, want, got)
		}
	}
}

// A chat too long for its model gets today's answer from every route,
// whether the window read it whole or as it arrived.
func TestAChatTooLongForTheModelAnswersAsBefore(t *testing.T) {
	whole := visionWindow(t, nil, &memContent{})
	staged := stagedWindow(t, &memContent{})
	long := strings.TrimSuffix(strings.Repeat(`{"role":"user","content":"too long for the model `+strings.Repeat("q", 1000)+`"},`, 3000), ",")
	for _, c := range []struct{ path, body string }{
		{"/v1/chat/completions", `{"model":"` + model + `","messages":[` + long + `]}`},
		{"/v1/messages", `{"model":"` + model + `","max_tokens":8,"messages":[` + long + `]}`},
		{"/api/chat", `{"model":"` + model + `","stream":false,"messages":[` + long + `]}`},
		{"/api/generate", `{"model":"` + model + `","stream":false,"prompt":"too long for the model ` + strings.Repeat("q", 3<<20) + `"}`},
	} {
		want, got := answerOf(t, whole, c.path, c.body), answerOf(t, staged, c.path, c.body)
		if got != want || !strings.HasPrefix(got, "400 ") {
			t.Errorf("%s:\n read whole:    %.300s\n read arriving: %.300s", c.path, want, got)
		}
	}
}

// An endless messages body whose every message carries a cache mark is
// refused once what it keeps passes the caller's share: the window stops
// reading long before the body's fixed end.
func TestEndlessCacheMarksStopAtTheShare(t *testing.T) {
	f := stagedWindow(t, &memContent{})
	unit := `{"role":"user","content":[{"type":"text","text":"a","cache_control":{"type":"ephemeral"}}]},`
	chunk := []byte(strings.Repeat(unit, (64<<10)/len(unit)))
	resp, written := endlessUnits(t, f, "/v1/messages", `{"model":"`+model+`","max_tokens":8,"messages":[`, chunk)
	if written >= endlessBytes/2 {
		t.Fatalf("the window read %d MiB of marked messages: %s", written>>20, resp.Status)
	}
	if resp.StatusCode < 400 {
		t.Fatalf("an endless marked body: %s", resp.Status)
	}
}

// A store that stops taking a chat's lists or texts answers by the kind of
// its failure (testdata/store-failures.json): one that did not answer this
// time is 503, which the caller sends again; one that refused for good
// answers store_refused with its words, which the caller does not retry.
// Neither reads as a chat too long, which the caller would shorten.
func TestAFailingStoreIsNoChatTooLong(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "testdata", "store-failures.json"))
	if err != nil {
		t.Fatal(err)
	}
	var table struct{ Rows []struct{ Kind string } }
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatal(err)
	}
	kinds := map[string]bool{}
	for _, row := range table.Rows {
		kinds[row.Kind] = true
	}
	// The window stores through a stage: its failures are a write that
	// fails, or fails for good. Full is a disk with no room, a refusal for
	// good. Forbidden and cannot_travel are answered where the window
	// opens a stage and where it cuts, by their own tests.
	fails := map[string]error{
		"unavailable": errors.New("the store stopped taking bytes"),
		"refused":     fmt.Errorf("%w: the program's stored texts are at their limit", ErrStoreRefused),
		"full":        fmt.Errorf("%w: the disk is full on disk C:", ErrStoreRefused),
	}
	want := map[string]string{"unavailable": "503 ", "refused": "400 ", "full": "400 "}
	long := strings.TrimSuffix(strings.Repeat(`{"role":"user","content":"`+strings.Repeat("q", 1000)+`"},`, 3000), ",")
	text := `{"role":"user","content":"` + strings.Repeat("t", 2<<20) + `"}`
	for kind, fail := range fails {
		if !kinds[kind] {
			t.Fatalf("the shared table has no kind %q", kind)
		}
		f := stagedWindow(t, &memContent{failWrites: fail})
		for name, messages := range map[string]string{"lists": long, "a text past one frame": text} {
			got := answerOf(t, f, "/v1/chat/completions", `{"model":"`+model+`","messages":[`+messages+`]}`)
			if !strings.HasPrefix(got, want[kind]) || strings.Contains(got, "context_length_exceeded") ||
				kind != "unavailable" && !strings.Contains(got, "store_refused") {
				t.Errorf("%s, store %s: %s", name, kind, got)
			}
		}
	}
}
