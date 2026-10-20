package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
	router "github.com/openabstractions/abstraction-router/go"
)

// onePixelPNG is a 1x1 PNG, as base64.
const onePixelPNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="

// memContent is a content store in memory: the window stores a caller's
// uploads in it and the provider resolves them for the same caller. refuse
// makes every store forbidden, as a missing content.write grant does.
type memContent struct {
	mu     sync.Mutex
	blobs  map[string][]byte
	refuse bool
	// most, when set, is the largest blob the store takes.
	most   int
	writes []string
	// refuseProfile is an input profile the stage refuses; profiles are
	// those it was asked for, holds each stored input's request holds, and
	// staged the bytes written to stages.
	refuseProfile string
	refuseReason  string
	// open counts stages neither committed nor discarded.
	open     int
	profiles []string
	holds    map[string]int
	staged   int64
	// dir, when set, keeps staged objects in files there; files names them.
	dir   string
	files map[string]string
	// failWrites, when set, is the error every stage write fails with, as
	// a store that stops taking bytes does.
	failWrites error
}

func (m *memContent) write(_ context.Context, s inference.Subject, digest string, data []byte) inference.ContentOutcome {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes = append(m.writes, s.Program+" "+digest)
	if m.refuse {
		return inference.ContentForbidden
	}
	if m.most > 0 && len(data) > m.most {
		return inference.ContentTooLarge
	}
	if gatewayDigest(data) != digest {
		return inference.ContentUnknown
	}
	if m.blobs == nil {
		m.blobs = map[string][]byte{}
	}
	m.blobs[s.Program+" "+digest] = append([]byte(nil), data...)
	return inference.ContentResolved
}

func (m *memContent) read(_ context.Context, s inference.Subject, digest string, limit int64) ([]byte, inference.ContentOutcome) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.blob(s.Program + " " + digest)
	switch {
	case !ok:
		return nil, inference.ContentUnknown
	case int64(len(data)) > limit:
		return nil, inference.ContentTooLarge
	}
	return data, inference.ContentResolved
}

func (m *memContent) stored() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.writes...)
}

// visionWindow is the fields window with a content store, over a host that
// declares caps for model (nil declares none).
func visionWindow(t *testing.T, caps *router.ModelCapabilities, content *memContent) *fixture {
	t.Helper()
	const program = "/apps/vision-client"
	subject := inference.Subject{Account: account(t), Program: program}
	f := setupWith(t, fixtureOptions{bind: func(net.Conn, time.Time) (Bound, error) { return fixedBound{subject}, nil }, caps: caps, content: content})
	f.grant("oalk-fields", program, true)
	return f
}

// upstreamImages is every image data URL of the last chat request the model
// server received.
func upstreamImages(t *testing.T, f *fixture) []string {
	t.Helper()
	var urls []string
	for _, m := range sentUpstream(t, f)["messages"].([]any) {
		parts, _ := m.(map[string]any)["content"].([]any)
		for _, p := range parts {
			part := p.(map[string]any)
			if part["type"] == "image_url" {
				urls = append(urls, part["image_url"].(map[string]any)["url"].(string))
			}
		}
	}
	return urls
}

// A screenshot an OpenAI client sends as an image_url data URL is stored for
// the calling program once per digest, reaches chat@3 as an image part, and
// the vision model's server receives the same bytes (GATEWAY-VISION-INPUT).
func TestAnImageURLDataURLReachesTheVisionModel(t *testing.T) {
	content := &memContent{}
	f := visionWindow(t, nil, content)
	image := map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + onePixelPNG, "detail": "auto"}}
	body, _ := json.Marshal(map[string]any{"model": model, "messages": []any{map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "text", "text": "What is in this screenshot?"}, image, image}}}})
	code, out := postChat(t, f, string(body))
	if !served(code, out) {
		t.Fatalf("status %d body %v", code, out)
	}
	want := "data:image/png;base64," + onePixelPNG
	if urls := upstreamImages(t, f); len(urls) != 2 || urls[0] != want || urls[1] != want {
		t.Fatalf("the model server received images %q, want the client's twice", urls)
	}
	raw, _ := base64.StdEncoding.DecodeString(onePixelPNG)
	if stored := content.stored(); len(stored) != 1 || stored[0] != "/apps/vision-client "+gatewayDigest(raw) {
		t.Fatalf("stored %q, want the image once for the caller", stored)
	}
}

// An Anthropic client's base64 image block reaches the vision model the same
// way, streamed and plain.
func TestAnAnthropicBase64ImageReachesTheVisionModel(t *testing.T) {
	content := &memContent{}
	f := visionWindow(t, nil, content)
	body, _ := json.Marshal(map[string]any{"model": model, "max_tokens": 64, "messages": []any{map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": onePixelPNG}},
		map[string]any{"type": "text", "text": "Describe it."}}}}})
	code, raw := post(t, f, "/v1/messages", string(body))
	if code != http.StatusOK || !strings.Contains(string(raw), "Hello from the window") {
		t.Fatalf("plain: %d %s", code, raw)
	}
	if urls := upstreamImages(t, f); len(urls) != 1 || urls[0] != "data:image/png;base64,"+onePixelPNG {
		t.Fatalf("the model server received images %q", urls)
	}
	stream := strings.TrimSuffix(string(body), "}") + `,"stream":true}`
	code, raw = post(t, f, "/v1/messages", stream)
	if code != http.StatusOK || !strings.Contains(string(raw), "event: message_stop") || len(upstreamImages(t, f)) != 1 {
		t.Fatalf("stream: %d %s", code, raw)
	}
}

// A remote image URL is refused 400 naming it on both wires, and nothing is
// stored or sent; bytes that are no image are an invalid request.
func TestARemoteOrBrokenImageIsRefusedBeforeTheStore(t *testing.T) {
	content := &memContent{}
	f := visionWindow(t, nil, content)
	cases := []struct {
		path, body, code, says string
	}{
		{"/v1/chat/completions", `{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]}]}`,
			"unsupported", "image_url with a remote URL is not supported"},
		{"/v1/messages", `{"model":"` + model + `","max_tokens":8,"messages":[{"role":"user","content":[{"type":"image","source":{"type":"url","url":"https://example.com/a.png"}}]}]}`,
			"unsupported", "image with a url source is not supported"},
		{"/v1/chat/completions", `{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,aGVsbG8="}}]}]}`,
			"invalid", "invalid: window:image_url is not a PNG, JPEG, GIF or WebP image"},
		{"/v1/chat/completions", `{"model":"` + model + `","messages":[{"role":"system","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + onePixelPNG + `"}}]}]}`,
			"unsupported", "image content in a system message is not supported"},
	}
	for _, c := range cases {
		code, raw := post(t, f, c.path, c.body)
		var out errorEnvelope
		if err := json.Unmarshal(raw, &out); err != nil || code != http.StatusBadRequest || out.Error.Code != c.code || !strings.HasPrefix(out.Error.Message, c.says) {
			t.Fatalf("%s %s: %d %s", c.path, c.body, code, raw)
		}
	}
	if stored := content.stored(); len(stored) != 0 || f.up.chats.Load() != 0 {
		t.Fatalf("a refused image was stored %q or sent %d times", stored, f.up.chats.Load())
	}
}

// A model whose host declares text input only refuses an image with 501, and
// the answer names the client's content and the model.
func TestATextOnlyModelRefusesImageContentNamingIt(t *testing.T) {
	f := visionWindow(t, &router.ModelCapabilities{Input: []string{"text"}, Output: []string{"text"}}, &memContent{})
	body := `{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + onePixelPNG + `"}}]}]}`
	code, out := postChat(t, f, body)
	e, _ := out["error"].(map[string]any)
	message, _ := e["message"].(string)
	if code != http.StatusNotImplemented || e["code"] != "unsupported" || e["type"] != "invalid_request_error" ||
		!strings.HasPrefix(message, `image content is not supported by the model "`+model+`"`) || f.up.chats.Load() != 0 {
		t.Fatalf("status %d body %v", code, out)
	}
}

// A store refused for want of content.write answers 403 with the store's
// reason, and the model server is never asked.
func TestARefusedImageStoreStartsNothing(t *testing.T) {
	f := visionWindow(t, nil, &memContent{refuse: true})
	body := `{"model":"` + model + `","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + onePixelPNG + `"}}]}]}`
	code, out := postChat(t, f, body)
	e, _ := out["error"].(map[string]any)
	if code != http.StatusForbidden || !strings.Contains(e["message"].(string), storeRefusedReason) || f.up.chats.Load() != 0 {
		t.Fatalf("status %d body %v", code, out)
	}
	records := f.waitLogged(t, 1)
	if last := records[len(records)-1]; last.Outcome != "forbidden" || last.Reason != storeRefusedReason {
		t.Fatalf("record %+v", last)
	}
}

// A picture the store finds too large is refused in words that name it.
func TestAPictureOverItsBoundIsNamed(t *testing.T) {
	f := visionWindow(t, nil, &memContent{most: 8})
	body, _ := json.Marshal(map[string]any{"model": model, "messages": []any{map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + onePixelPNG}}}}}})
	code, out := postChat(t, f, string(body))
	problem, _ := out["error"].(map[string]any)
	if code != http.StatusBadRequest || problem["code"] != "invalid" || problem["message"] != "A message or picture in this chat is too large to send." {
		t.Fatalf("status %d body %v", code, out)
	}
}
