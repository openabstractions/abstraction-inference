package inference

import (
	"context"
	"errors"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatlists"
)

// readToolLists reads the request's stored tool lists into its tools as they
// arrive: listed tools first, in list order, then the inline ones. Each tool
// is checked as an inline one is, and the tools count against the caller's
// share until the operation drops its request (dropRequest) or Start refuses.
func (run *chat3Run) readToolLists(ctx context.Context) (wire.StartOutcome, string) {
	s, content := run.stored, &run.request.Content
	if s == nil || len(content.ToolLists) == 0 {
		return wire.StartOutcomeAccepted, ""
	}
	var tools []wire.ChatTool
	var pending int64
	take := func() error {
		if pending == 0 || s.requests == nil {
			pending = 0
			return nil
		}
		release, err := s.requests.Take(s.caller, pending)
		if err != nil {
			return err
		}
		pending = 0
		prior := run.toolsRelease
		run.toolsRelease = func() {
			release()
			if prior != nil {
				prior()
			}
		}
		return nil
	}
	refuse := func(err error) (wire.StartOutcome, string) {
		run.releaseTools()
		switch {
		case errors.Is(err, errToolInvalid):
			return wire.StartOutcomeInvalid, "tools"
		case errors.Is(err, chatlists.ErrNotTheList):
			return wire.StartOutcomeInvalid, "tool_lists"
		case errors.Is(err, listen.ErrFrameTooLarge):
			return wire.StartOutcomeInvalid, overflowReasonPrefix + "0:0"
		case errors.Is(err, listen.ErrRequestBusy):
			return wire.StartOutcomeUnavailable, requestBusyReason
		default:
			return wire.StartOutcomeUnavailable, "content:unavailable"
		}
	}
	for _, digest := range content.ToolLists {
		r, outcome, reason := s.openText(ctx, digest)
		if reason != "" {
			run.releaseTools()
			return outcome, reason
		}
		err := chatlists.ReadTools(r, digest, int(storedListMax), func(t *wire.ChatTool) error {
			if t.Name == "" || len(t.Name) > 64 || !nameChars(t.Name, "_-") || !jsonObject(t.Parameters) {
				return errToolInvalid
			}
			tools = append(tools, *t)
			if pending += toolWeight(t); pending >= chatlists.PieceBytes {
				return take()
			}
			return nil
		})
		//unchecked: a read-only stream; its read errors are the answer
		r.Close()
		if err == nil {
			err = take()
		}
		if err != nil {
			return refuse(err)
		}
	}
	content.Tools = append(tools, content.Tools...)
	return wire.StartOutcomeAccepted, ""
}

// errToolInvalid ends reading a tool list whose tool an inline one would
// not pass for.
var errToolInvalid = errors.New("inference: a listed tool is invalid")

// toolWeight is the memory one decoded tool is counted as: its strings and
// an object's share for the tool and its fields.
func toolWeight(t *wire.ChatTool) int64 {
	return int64(len(t.Name)+len(t.Description)+len(t.Parameters)) + 4*objectWeight
}

// releaseTools ends the count of the tools read from lists.
func (run *chat3Run) releaseTools() {
	if run != nil && run.toolsRelease != nil {
		run.toolsRelease()
		run.toolsRelease = nil
	}
}

// checkTools checks what reading the tool lists left to check: a named tool
// choice names a tool, and a strict tool goes only to a model that declares
// strict tools.
func (run *chat3Run) checkTools() (wire.StartOutcome, string) {
	content := run.request.Content
	if len(content.ToolLists) == 0 {
		return wire.StartOutcomeAccepted, ""
	}
	if o := content.Options; o != nil && o.ToolChoice != nil && o.ToolChoice.Kind == wire.ChatToolChoiceKindNamed {
		found := false
		for _, tool := range content.Tools {
			found = found || tool.Name == o.ToolChoice.Name
		}
		if !found {
			return wire.StartOutcomeInvalid, "tool_choice:name"
		}
	}
	if !run.strictTools {
		for _, tool := range content.Tools {
			if tool.Strict != nil && *tool.Strict {
				return wire.StartOutcomeUnsupportedFeature, "feature:strict-tools"
			}
		}
	}
	return wire.StartOutcomeAccepted, ""
}
