package inference

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

func TestMeasureChatInputBoundsAndPrivacy(t *testing.T) {
	system := wire.ChatMessage{Role: wire.RoleSystem, Parts: []wire.ChatInputPart{{Text: "é\t \n好α"}}}
	for range 17 {
		system.Parts = append(system.Parts, wire.ChatInputPart{Text: "xxxxxx"})
	}
	content := wire.ChatContentV4{Messages: []wire.ChatMessage{
		system,
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Text: "héllo"}}},
		{Role: wire.RoleAssistant, Parts: []wire.ChatInputPart{{Name: "do_not_emit", CallID: "hidden-id", Arguments: `{"x":"secret"}`}}},
	}}
	for _, descriptionBytes := range []int{8, 2, 15, 0, 1, 8, 9} {
		content.Tools = append(content.Tools, wire.ChatTool{Name: "private-tool", Description: strings.Repeat("d", descriptionBytes), Parameters: `{}`})
	}
	size := measureChatInput(content)
	if size.SystemPartCount != 18 || len(size.SystemParts) != 16 ||
		size.System != (chatInputTextSize{Bytes: 112, EstimatedTokens: 18}) ||
		size.SystemParts[0] != (chatInputTextSize{Bytes: 10, EstimatedTokens: 1}) ||
		size.SystemParts[15] != (chatInputTextSize{Bytes: 6, EstimatedTokens: 1}) {
		t.Fatalf("system sizes: %+v", size)
	}
	if size.NonSystemMessageCount != 2 || size.NonSystemMessages != (chatInputTextSize{Bytes: 31, EstimatedTokens: 5}) {
		t.Fatalf("non-system messages: %+v", size)
	}
	if size.ToolCount != 7 || size.ToolBytes != 141 || !slices.Equal(size.LargestToolBytes, []int64{29, 23, 22, 22, 16}) {
		t.Fatalf("tool sizes: %+v", size)
	}
	wireBytes, err := json.Marshal(size)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"private-tool", "do_not_emit", "hidden-id", "secret", "xxxxxx", "héllo"} {
		if strings.Contains(string(wireBytes), text) {
			t.Fatalf("measurement retained a fixture value: %s", text)
		}
	}
}

func TestMeasureChatInputEmpty(t *testing.T) {
	size := measureChatInput(wire.ChatContentV4{})
	if size.SystemPartCount != 0 || len(size.SystemParts) != 0 || size.System.Bytes != 0 || size.System.EstimatedTokens != 0 ||
		size.ToolCount != 0 || size.ToolBytes != 0 || len(size.LargestToolBytes) != 0 ||
		size.NonSystemMessageCount != 0 || size.NonSystemMessages.Bytes != 0 || size.NonSystemMessages.EstimatedTokens != 0 {
		t.Fatalf("empty request sizes: %+v", size)
	}
}

func TestChat3InputSizeNeedsNativeEvidenceAndRetention(t *testing.T) {
	run := &chat3Run{request: wire.RequestV4{Content: wire.ChatContentV4{Messages: []wire.ChatMessage{
		{Role: wire.RoleUser, Parts: []wire.ChatInputPart{{Text: "private fixture"}}},
	}}}}
	if got := run.inputSize(); got != nil {
		t.Fatal("an unattested occurrence acquired a measurement")
	}
	run.measureNativeInput = true
	if got := run.inputSize(); got == nil || got.NonSystemMessages.Bytes != 15 {
		t.Fatalf("native measurement: %+v", got)
	}
	run.request.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeNoRetention}
	if got := run.inputSize(); got != nil {
		t.Fatal("a no-retention occurrence acquired a measurement")
	}
}
