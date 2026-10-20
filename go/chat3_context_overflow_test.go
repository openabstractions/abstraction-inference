package inference

import (
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

func chat3Terminal(t *testing.T, client *wire.ChatV3Client, request wire.RequestV3) (string, *wire.ChatResult) {
	t.Helper()
	a, err := client.Start(request)
	if err != nil || a.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("admission %+v %v", a, err)
	}
	var text strings.Builder
	var end *wire.ChatResult
	cursor := int64(0)
	for steps := 0; steps < 100 && end == nil; steps++ {
		page, err := client.Observe(a.Request, cursor, 256, 65536, 1000)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observe: %+v %v", page, err)
		}
		cursor = page.Next
		for _, event := range page.Events {
			if event.Part != nil {
				text.WriteString(event.Part.Text)
			}
			if event.End != nil {
				end = event.End
			}
		}
	}
	if end == nil {
		t.Fatal("chat did not end")
	}
	return text.String(), end
}

// chat3OverflowRun runs a chat with one earlier exchange before its newest
// message, which its client could compact.
func chat3OverflowRun(t *testing.T, kind string, configure func(*fixture)) (string, *wire.ChatResult, *fixture) {
	t.Helper()
	return chat3OverflowRunOf(t, kind, configure, true)
}

func chat3OverflowRunOf(t *testing.T, kind string, configure func(*fixture), history bool) (string, *wire.ChatResult, *fixture) {
	t.Helper()
	f := setup(t, kind, nil)
	if configure != nil {
		configure(f)
	}
	client := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
	request := chat3HostedRequest(t, client)
	if history {
		earlier := []wire.ChatMessage{
			{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "earlier question"}}},
			{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Kind: wire.PartKindText, Text: "earlier answer"}}},
		}
		request.Content.Messages = append(earlier, request.Content.Messages...)
	}
	if kind == router.WireAnthropicMessages {
		request.Target.Model = "claude-sonnet-5"
		request.Content.Credential = "anthropic"
	} else {
		request.Target.Model = "anthropic/claude-sonnet-5"
		request.Content.Credential = "openrouter"
	}
	text, end := chat3Terminal(t, client, request)
	return text, end, f
}

func TestChat3HttpContextOverflowAnd413OnBothWires(t *testing.T) {
	openAICases := []struct {
		name   string
		status int
		body   string
		reason string
	}{
		{"openai compatible message", 400, `{"error":{"message":"This model's maximum context length is 8192 tokens. However, your messages resulted in 9000 tokens. ` + overflowSecret + `","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}`, "upstream:context_length_exceeded:8192:9000"},
		{"code without numbers", 400, `{"error":{"message":"` + overflowSecret + `","code":"context_length_exceeded"}}`, "upstream:context_length_exceeded:0:0"},
		{"413 reads as overflow", 413, `{"error":{"message":"payload too large"}}`, "upstream:context_length_exceeded:0:0"},
	}
	for _, tc := range openAICases {
		t.Run("openai/"+tc.name, func(t *testing.T) {
			_, end, _ := chat3OverflowRun(t, router.WireOpenAICompatible, func(f *fixture) {
				f.up.chatStatus, f.up.chatBody = tc.status, tc.body
			})
			if end.Outcome != wire.ChatResultOutcomeFailed || end.Cause != tc.reason {
				t.Fatalf("terminal %s/%s, want failed/%s", end.Outcome, end.Cause, tc.reason)
			}
			if strings.Contains(end.Cause, overflowSecret) {
				t.Fatalf("terminal cause leaked upstream detail: %q", end.Cause)
			}
		})
	}
	anthropicCases := []struct {
		name   string
		status int
		body   string
		reason string
	}{
		{"anthropic messages", 400, `{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens > 200000 maximum ` + overflowSecret + `"}}`, "upstream:context_length_exceeded:200000:210000"},
		{"413 reads as overflow", 413, `{"error":{"message":"payload too large"}}`, "upstream:context_length_exceeded:0:0"},
	}
	for _, tc := range anthropicCases {
		t.Run("anthropic/"+tc.name, func(t *testing.T) {
			_, end, _ := chat3OverflowRun(t, router.WireAnthropicMessages, func(f *fixture) {
				f.up.chatStatus, f.up.chatBody = tc.status, tc.body
			})
			if end.Outcome != wire.ChatResultOutcomeFailed || end.Cause != tc.reason {
				t.Fatalf("terminal %s/%s, want failed/%s", end.Outcome, end.Cause, tc.reason)
			}
			if strings.Contains(end.Cause, overflowSecret) {
				t.Fatalf("terminal cause leaked upstream detail: %q", end.Cause)
			}
		})
	}
}

func TestChat3StreamContextOverflowOnBothWires(t *testing.T) {
	llamaError := `{"error":{"code":400,"message":"the request exceeds the available context size, try increasing it ` + overflowSecret + `","type":"exceed_context_size_error","n_prompt_tokens":8219,"n_ctx":4096}}`
	for _, tc := range []struct {
		name        string
		kind        string
		chunks      []string
		streamError string
		reason      string
		partial     string
	}{
		{"openai overflow then EOF", router.WireOpenAICompatible, nil, llamaError, "upstream:context_length_exceeded:4096:8219", ""},
		{"openai overflow after partial output", router.WireOpenAICompatible, []string{"partial"}, llamaError, "upstream:context_length_exceeded:4096:8219", "partial"},
		{"openai code without numbers", router.WireOpenAICompatible, nil, `{"error":{"message":"` + overflowSecret + `","code":"context_length_exceeded"}}`, "upstream:context_length_exceeded:0:0", ""},
		{"anthropic overflow event", router.WireAnthropicMessages, nil, `{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens > 200000 maximum ` + overflowSecret + `"}}`, "upstream:context_length_exceeded:200000:210000", ""},
		{"openai other stream error", router.WireOpenAICompatible, nil, `{"error":{"message":"backend crashed ` + overflowSecret + `","type":"server_error"}}`, "upstream:error", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text, end, _ := chat3OverflowRun(t, tc.kind, func(f *fixture) {
				f.up.chunks, f.up.streamError = tc.chunks, tc.streamError
			})
			if end.Outcome != wire.ChatResultOutcomeFailed || !strings.HasPrefix(end.Cause, tc.reason) {
				t.Fatalf("terminal %s/%s, want failed/%s", end.Outcome, end.Cause, tc.reason)
			}
			if tc.reason != "upstream:error" && end.Cause != tc.reason {
				t.Fatalf("terminal cause %q, want %q", end.Cause, tc.reason)
			}
			if text != tc.partial {
				t.Fatalf("partial text %q, want %q", text, tc.partial)
			}
			if strings.Contains(end.Cause, overflowSecret) {
				t.Fatalf("terminal cause leaked upstream detail: %q", end.Cause)
			}
		})
	}
}

func TestChat3ContextWindowFinishOnBothWires(t *testing.T) {
	for _, kind := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages} {
		t.Run(kind, func(t *testing.T) {
			_, end, _ := chat3OverflowRun(t, kind, func(f *fixture) {
				f.up.chatFinish = "model_context_window_exceeded"
			})
			if end.Outcome != wire.ChatResultOutcomeCompleted || end.FinishReason == nil || *end.FinishReason != wire.FinishReasonContextWindow {
				t.Fatalf("terminal %s/%v", end.Outcome, end.FinishReason)
			}
		})
	}
}

// A host's 413 on a chat with earlier messages is the chat's overflow, so the
// app compacts and carries on. A chat of only its newest message compacts no
// further, and the same 413 is content:too-large there. Before, every chat 413
// read as the overflow, and the app compacted into the same refusal.
func TestChat413IsOverflowWithHistory(t *testing.T) {
	const words = `{"error":{"message":"request entity exceeds 20 MB"}}`
	for _, kind := range []string{router.WireOpenAICompatible, router.WireAnthropicMessages} {
		t.Run(kind, func(t *testing.T) {
			tooLarge := func(f *fixture) { f.up.chatStatus, f.up.chatBody = 413, words }
			if _, end, _ := chat3OverflowRunOf(t, kind, tooLarge, true); end.Outcome != wire.ChatResultOutcomeFailed || end.Cause != "upstream:context_length_exceeded:0:0" {
				t.Fatalf("two turns: %s/%q, want the chat's overflow", end.Outcome, end.Cause)
			}
			if _, end, _ := chat3OverflowRunOf(t, kind, tooLarge, false); end.Outcome != wire.ChatResultOutcomeFailed || !strings.HasPrefix(end.Cause, "content:too-large") {
				t.Fatalf("one message: %s/%q, want content:too-large", end.Outcome, end.Cause)
			}
		})
	}
}

// A host's 413 on transcription and embed is content:too-large: a shorter
// conversation would not help there. Before, those read as a refusal
// upstream:413.
func TestHost413IsContentTooLarge(t *testing.T) {
	const words = `{"error":{"message":"request entity exceeds 20 MB"}}`
	t.Run("transcription", func(t *testing.T) {
		f, audio := transcriptionFixture(t, nil)
		f.up.tooLarge = words
		a := f.provider.StartTranscription(t.Context(), caller, transcriptionRequest(audio))
		if a.Outcome != wire.StartOutcomeAccepted {
			t.Fatalf("admission %+v", a)
		}
		_, end := drainTranscription(t, f.provider, caller, a.Operation, 0)
		if end.Outcome != wire.ReplyOutcomeInvalid || end.Reason != "content:too-large" {
			t.Fatalf("end %+v, want invalid content:too-large", end)
		}
	})
	t.Run("embed", func(t *testing.T) {
		f := setup(t, router.WireOpenAICompatible, nil)
		f.up.tooLarge = words
		if e := f.provider.Embed(t.Context(), caller, embedRequest("x")); e.Outcome != wire.EmbedOutcomeInvalid || e.Reason != "content:too-large" {
			t.Fatalf("embed %+v, want invalid content:too-large", e)
		}
	})
}
