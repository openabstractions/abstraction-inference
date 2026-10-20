// Package chatversion spells one chat request in chat@3's and chat@4's
// records. Both versions run on one implementation, and a chat@4 client
// falls back to chat@3 on a runtime before 0.9.1.
package chatversion

import (
	"errors"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// Level is the level a chat@3 effort word names: the same word.
func Level(effort wire.ChatReasoningEffort) wire.ChatReasoningLevel {
	return wire.ChatReasoningLevel(effort.String())
}

// Effort is the chat@3 word nearest a level: max reads as high and on as
// medium, and approximated says so. A level chat@3 has no near word for is
// false.
func Effort(level wire.ChatReasoningLevel) (effort wire.ChatReasoningEffort, approximated, ok bool) {
	switch level {
	case wire.ChatReasoningLevelMax:
		return wire.ChatReasoningEffortHigh, true, true
	case wire.ChatReasoningLevelOn:
		return wire.ChatReasoningEffortMedium, true, true
	}
	effort, ok = wire.ParseChatReasoningEffort(string(level))
	return effort, !ok, ok
}

// Up is a chat@3 request as chat@4 spells it.
func Up(request wire.RequestV3) wire.RequestV4 {
	content := wire.ChatContentV4{Messages: request.Content.Messages, Tools: request.Content.Tools, Extensions: request.Content.Extensions,
		RequiredExtensions: request.Content.RequiredExtensions, Guarantees: request.Content.Guarantees, Credential: request.Content.Credential}
	if o := request.Content.Options; o != nil {
		options := wire.ChatOptionsV4{MaxOutput: o.MaxOutput, Temperature: o.Temperature, Stop: o.Stop, JSONSchema: o.JSONSchema, ToolChoice: o.ToolChoice, ParallelTools: o.ParallelTools}
		if r := o.Reasoning; r != nil {
			options.Reasoning = &wire.ChatReasoningV4{Level: Level(r.Effort), Budget: r.Budget}
		}
		content.Options = &options
	}
	return wire.RequestV4{Identity: request.Identity, Target: request.Target, Content: content, ModelRef: request.ModelRef, Conversation: request.Conversation, Use: request.Use}
}

// Down is a chat@4 request as chat@3 spells it, with its level the nearest
// chat@3 word (Effort); approximated reports a level that changed or went.
// It is false for a request with stored lists or text parts by digest,
// which chat@3 lacks.
func Down(request wire.RequestV4) (older wire.RequestV3, approximated, ok bool) {
	if len(request.Content.MessageLists) > 0 || TextByDigest(request.Content.Messages) {
		return wire.RequestV3{}, false, false
	}
	content := wire.ChatContent{Messages: request.Content.Messages, Tools: request.Content.Tools, Extensions: request.Content.Extensions,
		RequiredExtensions: request.Content.RequiredExtensions, Guarantees: request.Content.Guarantees, Credential: request.Content.Credential}
	if o := request.Content.Options; o != nil {
		options := wire.ChatOptions{MaxOutput: o.MaxOutput, Temperature: o.Temperature, Stop: o.Stop, JSONSchema: o.JSONSchema, ToolChoice: o.ToolChoice, ParallelTools: o.ParallelTools}
		if r := o.Reasoning; r != nil {
			effort, changed, known := Effort(r.Level)
			if known {
				options.Reasoning = &wire.ChatReasoning{Effort: effort, Budget: r.Budget}
			}
			approximated = changed
		}
		content.Options = &options
	}
	return wire.RequestV3{Identity: request.Identity, Target: request.Target, Content: content, ModelRef: request.ModelRef, Conversation: request.Conversation, Use: request.Use}, approximated, true
}

// TextByDigest reports a text, tool call or tool result part named by
// digest.
func TextByDigest(messages []wire.ChatMessage) bool {
	for _, message := range messages {
		for _, part := range message.Parts {
			if part.Digest != "" && part.Kind != wire.PartKindImage {
				return true
			}
		}
	}
	return false
}

// UnknownVersion reports a peer that does not serve the version called: it
// answers unknown_method, unknown_service or unknown_version.
func UnknownVersion(err error) bool {
	var service *wire.ServiceError
	if !errors.As(err, &service) || service == nil {
		return false
	}
	switch service.Code {
	case wire.ServiceErrorCodeUnknownMethod, wire.ServiceErrorCodeUnknownService, wire.ServiceErrorCodeUnknownVersion:
		return true
	}
	return false
}
