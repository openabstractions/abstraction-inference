package inference

import (
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// Chat and embeddings share a hosted provider and a credential name. Each
// operation still applies the fake credential under its own consumer name
// and reports the usage returned for its own request.
func TestHostedChatAndEmbeddingKeepTheirOwnRequestsAndUsage(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, func(cfg *Config) { cfg.SingleSend = true })
	usesBefore := f.applier.count()
	chat := f.provider.Start(t.Context(), caller, hostedRequest("openrouter"))
	if chat.Outcome != wire.StartOutcomeAccepted {
		t.Fatalf("hosted chat admission: %+v", chat)
	}
	text, chatReply, _ := drain(t, f.provider, caller, chat.Operation)
	if text != "Hello!" || chatReply.Outcome != wire.ReplyOutcomeCompleted || chatReply.Usage.Input != 7 || chatReply.Usage.Output != 3 {
		t.Fatalf("hosted chat result: %q, %+v", text, chatReply)
	}
	f.waitLogged(t, 1)

	embedding := f.provider.Embed(t.Context(), caller, embedRequest("first", "second"))
	if embedding.Outcome != wire.EmbedOutcomeCompleted || len(embedding.Vectors) != 2 || embedding.Usage.Input != 4 {
		t.Fatalf("hosted embedding result: %+v", embedding)
	}
	records := f.waitLogged(t, 2)
	if len(records) != 2 || records[0].TokensIn != 7 || records[0].TokensOut != 3 || records[1].TokensIn != 4 || records[1].Profile != router.ProfileEmbed {
		t.Fatalf("recorded hosted usage: %+v", records)
	}

	f.applier.mu.Lock()
	uses := append([]string(nil), f.applier.uses[usesBefore:]...)
	f.applier.mu.Unlock()
	target := router.Target(f.up.server.URL)
	wantUses := []string{
		caller.Program + " " + Contract + " openrouter " + target,
		caller.Program + " " + EmbedContract + " openrouter " + target,
	}
	if !slices.Equal(uses, wantUses) {
		t.Fatalf("hosted credential applications: %v", uses)
	}

	requests := f.up.posts()
	wantPaths := []string{"/api/v1/chat/completions", "/api/v1/embeddings"}
	if len(requests) != len(wantPaths) {
		t.Fatalf("fixture received %d hosted requests, want %d", len(requests), len(wantPaths))
	}
	if requests[0].connection == requests[1].connection {
		t.Fatal("chat and embeddings shared a connection")
	}
	for i, request := range requests {
		var body struct {
			Model string `json:"model"`
		}
		if request.method != http.MethodPost || request.path != wantPaths[i] ||
			!slices.Equal(request.header.Values("Authorization"), []string{"Bearer " + secret}) ||
			json.Unmarshal([]byte(request.body), &body) != nil || body.Model != "anthropic/claude-sonnet-5" {
			t.Errorf("unexpected hosted request %d, method %q, path %q, model %q", i, request.method, request.path, body.Model)
		}
		if request.connection == 0 || request.protocol != "HTTP/1.1" || !request.close {
			t.Errorf("request %d reached connection %d with protocol %q and close %t", i, request.connection, request.protocol, request.close)
		}
	}
}
