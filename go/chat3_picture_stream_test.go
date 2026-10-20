package inference

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestPictureStreamsWithNoBoundOfOurOwn sends a 21 MiB picture, past the old
// 20 MiB bound, in a chat to an OpenAI-compatible upstream and to an
// Anthropic one. The runtime reads it from storage as a stream, checks it
// once, counts the body, and writes its base64 into the body as it reads it
// again; no whole read happens, and the upstream receives the picture's
// exact bytes.
func TestPictureStreamsWithNoBoundOfOurOwn(t *testing.T) {
	picture := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{0, 1, 2, 3, 0xfe}, 21<<20/5)...)
	digest := digestOf(picture)
	for _, kind := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages} {
		t.Run(kind, func(t *testing.T) {
			opens := 0
			f := setup(t, kind, func(c *Config) {
				c.ResolveContent = func(context.Context, Subject, string, int64) ([]byte, ContentOutcome) {
					t.Error("the picture was read whole")
					return nil, ContentUnavailable
				}
				c.OpenContent = func(ctx context.Context, subject Subject, requested string) (io.ReadCloser, ContentOutcome) {
					opens++
					if requested != digest || subject != caller || InputProfileFrom(ctx) != InputImage {
						t.Errorf("opened %s for %+v under %q", requested, subject, InputProfileFrom(ctx))
					}
					return io.NopCloser(bytes.NewReader(picture)), ContentResolved
				}
			})
			client := chat4Client(t, f.provider, caller)
			request := chat4HostedRequest(t, client)
			if kind == router.WireAnthropicMessages {
				request.Content.Credential = "anthropic"
			}
			request.Content.Messages[0].Parts = append(request.Content.Messages[0].Parts,
				wire.ChatInputPart{Kind: wire.PartKindImage, Digest: digest, MediaType: "image/png"})
			start, err := client.Start(request)
			if err != nil || start.Outcome != wire.ChatStartOutcomeAccepted {
				t.Fatalf("admission %+v %v", start, err)
			}
			select {
			case <-f.provider.visible(caller, start.Request).finished:
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
			posts := f.up.posts()
			if len(posts) != 1 || opens != 3 {
				t.Fatalf("%d posts, %d opens", len(posts), opens)
			}
			var body struct {
				Messages []struct {
					Content json.RawMessage
				}
			}
			if err := json.Unmarshal([]byte(posts[0].body), &body); err != nil || len(body.Messages) == 0 {
				t.Fatalf("%v", err)
			}
			var blocks []struct {
				ImageURL struct{ URL string } `json:"image_url"`
				Source   struct{ Data string }
			}
			if err := json.Unmarshal(body.Messages[len(body.Messages)-1].Content, &blocks); err != nil {
				t.Fatal(err)
			}
			var sent []byte
			for _, block := range blocks {
				encoded := block.Source.Data
				if url := block.ImageURL.URL; url != "" {
					encoded = strings.TrimPrefix(url, "data:image/png;base64,")
				}
				if encoded != "" {
					if sent, err = base64.StdEncoding.DecodeString(encoded); err != nil {
						t.Fatal(err)
					}
				}
			}
			if sha256.Sum256(sent) != sha256.Sum256(picture) {
				t.Fatalf("the upstream received %d bytes of a %d byte picture", len(sent), len(picture))
			}
		})
	}
}
