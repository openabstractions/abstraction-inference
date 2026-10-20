package inference

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatlists"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestListedToolsReachAnthropic: 300 tools of 10 KiB, cut into tool lists
// by the shared cutter, reach the model in order ahead of an inline tool; a
// cache mark finds a listed tool, and a mark past the last
// tool is dropped.
func TestListedToolsReachAnthropic(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireAnthropicMessages, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, client)
	request.Content.Credential = "anthropic"
	for i := range 300 {
		request.Content.Tools = append(request.Content.Tools, wire.ChatTool{Name: fmt.Sprintf("t%d", i),
			Description: strings.Repeat("d", 10<<10), Parameters: `{"type":"object"}`})
	}
	cutter := chatlists.NewCutter(int(storedListMax), func(p chatlists.Piece) error {
		at, err := p.Open()
		if err != nil {
			return err
		}
		data, err := io.ReadAll(io.NewSectionReader(at, 0, int64(p.Size)))
		if err != nil {
			return err
		}
		store.put(data)
		return nil
	})
	for _, m := range request.Content.Messages {
		if err := cutter.Add(m); err != nil {
			t.Fatal(err)
		}
	}
	cut, err := cutter.Finish(nil, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(cut.Content.ToolLists) < 3 || len(cut.Content.Tools) != 0 {
		t.Fatalf("the cut sent %d tools inline and %d tool lists", len(cut.Content.Tools), len(cut.Content.ToolLists))
	}
	const mark = `{"type":"ephemeral"}`
	cut.Content.Tools = []wire.ChatTool{{Name: "inline", Parameters: `{"type":"object"}`}}
	cut.Content.Extensions = map[string]string{anthropicCacheExtension: `{"tools":{"299":` + mark + `,"300":` + mark + `,"400":` + mark + `}}`}
	cut.Content.RequiredExtensions = []string{anthropicCacheExtension}
	start, err := client.Start(cut)
	if err != nil || start.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("admission %+v %v", start, err)
	}
	op := f.provider.visible(caller, start.Request)
	select {
	case <-op.finished:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	posts := f.up.posts()
	if len(posts) != 1 {
		t.Fatalf("%d bodies reached Anthropic", len(posts))
	}
	var body struct {
		Tools []struct {
			Name        string
			Description string
			Cache       json.RawMessage `json:"cache_control"`
		}
	}
	if err := json.Unmarshal([]byte(posts[0].body), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Tools) != 301 {
		t.Fatalf("%d tools reached Anthropic", len(body.Tools))
	}
	for i, tool := range body.Tools {
		want, cache := fmt.Sprintf("t%d", i), ""
		if i == 300 {
			want = "inline"
		}
		if i >= 299 {
			cache = mark
		}
		if tool.Name != want || i < 300 && len(tool.Description) != 10<<10 || string(tool.Cache) != cache {
			t.Fatalf("tool %d is %q with cache_control %s", i, tool.Name, tool.Cache)
		}
	}
	// The ended operation no longer counts the listed tools.
	if op.chat3.toolsRelease != nil {
		t.Fatal("the listed tools stay counted after the chat ended")
	}
}

// TestAListedToolIsCheckedAsAnInlineOne: a tool list holding a tool whose
// parameters are no JSON object is refused before any body is sent, as an
// inline one is.
func TestAListedToolIsCheckedAsAnInlineOne(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireAnthropicMessages, func(c *Config) { c.StoredText = store.open })
	client := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, client)
	request.Content.Credential = "anthropic"
	good := wire.ChatTool{Name: "listed", Parameters: `{"type":"object"}`}
	bad := strings.Replace(string(wire.EncodeChatToolAt(&good, 1)), `{\"type\":\"object\"}`, "[1]", 1)
	if !strings.Contains(bad, `"[1]"`) {
		t.Fatalf("no parameters to change in %s", bad)
	}
	request.Content.ToolLists = []string{store.put([]byte("[" + bad + "]"))}
	start, err := client.Start(request)
	if err != nil || start.Outcome != wire.ChatStartOutcomeInvalid || start.Reason != "tools" {
		t.Fatalf("admission %+v %v", start, err)
	}
	if posts := f.up.posts(); len(posts) != 0 {
		t.Fatalf("%d bodies reached the host", len(posts))
	}
}
