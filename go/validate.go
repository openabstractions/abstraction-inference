package inference

import (
	"encoding/json"
	"strings"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// The counts one chat request of any contract may hold.
const (
	MaxMessages = 65536
	// MaxMessageParts bounds a message's parts and replayed reasoning together.
	MaxMessageParts = 4096
	MaxTools        = 4096
)

func imageMediaType(mediaType string) bool {
	switch mediaType {
	case "image/jpeg", "image/png", "image/gif", "image/webp":
		return true
	}
	return false
}

func nameChars(s string, extra string) bool {
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune(extra, c)) {
			return false
		}
	}
	return true
}

// jsonObject reports whether text is one JSON object, or null, which a client
// writes for a tool call without input. It decodes nothing: text weighs only
// its bytes, whatever number of values it holds.
func jsonObject(text string) bool {
	trimmed := strings.Trim(text, " \t\r\n")
	return trimmed == "null" || strings.HasPrefix(trimmed, "{") && json.Valid([]byte(text))
}

// validate returns the reason an argument is invalid, or "".
func validate(req wire.Request) string { return validateWith(req, false, false) }

// validateWith is validate, where stored lets a text, tool_call or
// tool_result part name its text or arguments by digest (chat@3), and listed
// lets the inline messages be none when stored lists carry the chat.
func validateWith(req wire.Request, stored, listed bool) string {
	if req.Model == "" || len(req.Model) > 256 {
		return "model"
	}
	if len(req.Messages) < 1 && !listed || len(req.Messages) > MaxMessages {
		return "messages"
	}
	for _, m := range req.Messages {
		if reason := validateMessage(m, stored); reason != "" {
			return reason
		}
	}
	if len(req.Tools) > MaxTools {
		return "tools"
	}
	for _, t := range req.Tools {
		if t.Name == "" || len(t.Name) > 64 || !nameChars(t.Name, "_-") || !jsonObject(t.Parameters) {
			return "tools"
		}
	}
	return validateRequestRest(req)
}

// validateMessage returns the reason one message is invalid, or "". With
// stored, a text, tool_call or tool_result part may carry a sha256 digest in
// place of its text or arguments, with no media type.
func validateMessage(m wire.Message, stored bool) string {
	if !m.Role.Known() || len(m.Parts) < 1 || len(m.Parts) > MaxMessageParts {
		return "messages"
	}
	for _, part := range m.Parts {
		switch part.Kind {
		case wire.PartKindText:
			if part.Digest != "" && (!stored || !contentdigest.Valid(part.Digest) || part.Text != "") ||
				part.MediaType != "" || part.CallID != "" || part.Name != "" || part.Arguments != "" {
				return "part:text"
			}
		case wire.PartKindImage:
			if m.Role != wire.RoleUser || !contentdigest.Valid(part.Digest) || !imageMediaType(part.MediaType) || part.Text != "" || part.CallID != "" || part.Name != "" || part.Arguments != "" {
				return "part:image"
			}
		case wire.PartKindToolCall:
			if part.CallID == "" || part.Name == "" || part.Text != "" || part.MediaType != "" || part.Arguments != "" && !jsonObject(part.Arguments) ||
				part.Digest != "" && (!stored || !contentdigest.Valid(part.Digest) || part.Arguments != "") {
				return "part:tool_call"
			}
		case wire.PartKindToolResult:
			if part.CallID == "" || part.Name != "" || part.MediaType != "" || part.Arguments != "" ||
				part.Digest != "" && (!stored || !contentdigest.Valid(part.Digest) || part.Text != "") {
				return "part:tool_result"
			}
		default:
			return "part"
		}
	}
	return ""
}

// validateRequestRest checks a request's options, extensions, guarantees
// and credential.
func validateRequestRest(req wire.Request) string {
	if o := req.Options; o != nil {
		if o.MaxOutput < 0 || len(o.Stop) > 8 || o.Temperature != nil && (o.Temperature.Milli < 0 || o.Temperature.Milli > 2000) {
			return "options"
		}
		if o.JSONSchema != "" && !jsonObject(o.JSONSchema) {
			return "options"
		}
	}
	for key := range req.Extensions {
		owner, name, ok := strings.Cut(key, "/")
		if !ok || owner == "" || name == "" || len(key) > 128 {
			return "extensions"
		}
	}
	for _, key := range req.RequiredExtensions {
		if _, ok := req.Extensions[key]; !ok {
			return "extensions"
		}
	}
	local, hosted := false, false
	for _, g := range req.Guarantees {
		switch g {
		case wire.RequestGuaranteeLocalOnly:
			local = true
		case wire.RequestGuaranteeHostedAllowed:
			hosted = true
		default:
			return "guarantees"
		}
	}
	if local && hosted {
		return "guarantees"
	}
	if c := req.Credential; c != "" && (len(c) > 64 || !nameChars(c, "_-.")) {
		return "credential"
	}
	return ""
}
