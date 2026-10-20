package inference

import wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"

const (
	// Retain the first system sizes in request order. The aggregate still
	// counts every part in the validated request.
	chatInputSystemPartLimit  = 16
	chatInputLargestToolLimit = 5
)

type chatInputTextSize struct {
	Bytes           int64 `json:"bytes"`
	EstimatedTokens int64 `json:"estimated_tokens"`
}

// chatInputSize describes the decoded prompt fields the existing overflow
// estimator reads. It counts identifier lengths in the relevant text fields
// without retaining the identifiers. Opaque seals, image bytes, framing and
// model templates are outside this measurement.
type chatInputSize struct {
	System                chatInputTextSize   `json:"system"`
	SystemPartCount       int                 `json:"system_part_count"`
	SystemParts           []chatInputTextSize `json:"system_parts"`
	ToolCount             int                 `json:"tool_count"`
	ToolBytes             int64               `json:"tool_bytes"`
	LargestToolBytes      []int64             `json:"largest_tool_bytes"`
	NonSystemMessageCount int                 `json:"non_system_message_count"`
	NonSystemMessages     chatInputTextSize   `json:"non_system_messages"`
}

func (s *chat3Run) inputSize() *chatInputSize {
	if !s.measureNativeInput || chat3NoRetention(s.request.Content.Guarantees) {
		return nil
	}
	return measureChatInput(s.request.Content)
}

func measureChatInput(content wire.ChatContentV4) *chatInputSize {
	size := &chatInputSize{
		ToolCount:        len(content.Tools),
		SystemParts:      make([]chatInputTextSize, 0, chatInputSystemPartLimit),
		LargestToolBytes: []int64{},
	}
	var systemWeight, messageWeight int64
	for _, message := range content.Messages {
		system := message.Role == wire.RoleSystem
		if !system {
			size.NonSystemMessageCount++
		}
		for _, part := range message.Parts {
			bytes := int64(len(part.Text)) + int64(len(part.Name)) + int64(len(part.Arguments))
			weight := promptTextWeight(part.Text) + promptTextWeight(part.Name) + promptTextWeight(part.Arguments)
			if system {
				size.SystemPartCount++
				size.System.Bytes += bytes
				systemWeight += weight
				if len(size.SystemParts) < chatInputSystemPartLimit {
					size.SystemParts = append(size.SystemParts, chatInputTextSize{Bytes: bytes, EstimatedTokens: weight / promptBytesPerEstimatedToken})
				}
			} else {
				size.NonSystemMessages.Bytes += bytes
				messageWeight += weight
			}
		}
	}
	size.System.EstimatedTokens = systemWeight / promptBytesPerEstimatedToken
	size.NonSystemMessages.EstimatedTokens = messageWeight / promptBytesPerEstimatedToken

	var largest [chatInputLargestToolLimit]int64
	for _, tool := range content.Tools {
		bytes := int64(len(tool.Name)) + int64(len(tool.Description)) + int64(len(tool.Parameters))
		size.ToolBytes += bytes
		for i, larger := range largest {
			if bytes > larger {
				copy(largest[i+1:], largest[i:])
				largest[i] = bytes
				break
			}
		}
	}
	if size.ToolCount > 0 {
		size.LargestToolBytes = largest[:min(size.ToolCount, chatInputLargestToolLimit)]
	}
	return size
}
