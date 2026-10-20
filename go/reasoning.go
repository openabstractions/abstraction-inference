package inference

import (
	"log/slog"
	"strings"
	"sync"
	"time"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-resource/go/instrument"
	router "github.com/openabstractions/abstraction-router/go"
)

// ReasonReasoningOnly is the reason of a reply whose only output arrived as
// reasoning: no visible text and no tool call (INF-Q8).
const ReasonReasoningOnly = "upstream:reasoning_only"

// reasoningText accumulates streamed reasoning without exposing it as text.
type reasoningText struct {
	b    strings.Builder
	seen bool
}

func (r *reasoningText) add(s *string) {
	if s == nil || *s == "" {
		return
	}
	r.seen = true
	//unchecked: strings.Builder.WriteString never returns a non-nil error
	r.b.WriteString(*s)
}

// addChunk adds one OpenAI-compatible delta's trace. Some servers (vLLM)
// send the same trace as both reasoning_content and reasoning; the delta's
// reasoning_content is taken when present and reasoning otherwise, so the
// echo stays byte for byte.
func (r *reasoningText) addChunk(content, reasoning *string) {
	if content != nil && *content != "" {
		r.add(content)
		return
	}
	r.add(reasoning)
}

func (r *reasoningText) whole() string { return r.b.String() }

// reasoningEcho remembers the reasoning an OpenAI-compatible model server sent
// with a tool-call reply, keyed by the caller's account and program, the model
// server, the model and the call id, and puts it back byte for byte when the
// same caller returns that assistant turn (INF-Q9). chat@1 has no reasoning
// part, so clients cannot carry the trace; deepseek-reasoner refuses a
// tool-call turn without it (HTTP 400). Another program presenting the same
// call id receives nothing.
type reasoningEcho struct {
	mu       sync.Mutex
	trace    map[echoKey]*echoTrace
	pressure func() bool
}

type echoKey struct{ account, program, host, model, id string }

// Each completion creates a distinct set, even on the same clock tick.
// In-flight references protect the entire last request during partial replay.
type echoSet struct {
	used   time.Time
	active int
}

// All tool IDs in the same assistant turn share the trace.
type echoTrace struct {
	text   string
	set    *echoSet
	active int
}

var echoes = reasoningEcho{pressure: instrument.MemoryPressure}

// caller is the subject the stream's operation runs for, or none.
func (s *stream) caller() Subject {
	if s == nil || s.op == nil {
		return Subject{}
	}
	return s.op.subject
}

// begin restores the entire history under one lock. Keep each trace
// pinned through the upstream call, including overlapping requests.
func (e *reasoningEcho) begin(body map[string]any, subject Subject, host, model string) []*echoTrace {
	messages, _ := body["messages"].([]map[string]any)
	var held []*echoTrace
	missing := 0
	e.mu.Lock()
	for _, m := range messages {
		calls, _ := m["tool_calls"].([]map[string]any)
		if len(calls) == 0 {
			continue
		}
		found := false
		for _, call := range calls {
			id, _ := call["id"].(string)
			if trace := e.trace[echoKey{subject.Account, subject.Program, host, model, id}]; trace != nil {
				trace.active++
				trace.set.active++
				held = append(held, trace)
				if !found {
					m["reasoning_content"] = trace.text
					found = true
				}
			}
		}
		if !found {
			missing++
		}
	}
	e.mu.Unlock()
	if missing > 0 {
		slog.Warn("inference: missing reasoning for returned tool turns", "count", missing)
	}
	return held
}

func (e *reasoningEcho) finish(held []*echoTrace, subject Subject, host, model string, ids []string, text string, idle time.Duration) {
	if len(held) == 0 && (text == "" || len(ids) == 0) {
		return
	}
	pressure := e.pressure != nil && e.pressure()
	e.mu.Lock()
	set := &echoSet{used: time.Now()}
	for _, trace := range held {
		trace.set.active -= trace.active
		trace.active--
		trace.set = set
		set.active += trace.active
	}
	if text != "" && len(ids) > 0 {
		if e.trace == nil {
			e.trace = make(map[echoKey]*echoTrace)
		}
		trace := &echoTrace{text: text, set: set}
		for _, id := range ids {
			if id != "" {
				e.trace[echoKey{subject.Account, subject.Program, host, model, id}] = trace
			}
		}
	}
	var dropped, freed int
	if pressure {
		dropped, freed = e.releaseOldest(set.used.Add(-idle))
	}
	e.mu.Unlock()
	if dropped > 0 {
		slog.Warn("inference: released idle reasoning under memory pressure", "traces", dropped, "bytes", freed)
	}
}

// releaseOldest releases one whole idle set per pressure observation.
// The caller holds mu. A trace still used by a concurrent request stays.
func (e *reasoningEcho) releaseOldest(before time.Time) (int, int) {
	var oldest *echoSet
	for _, trace := range e.trace {
		set := trace.set
		if set.active == 0 && set.used.Before(before) && (oldest == nil || set.used.Before(oldest.used)) {
			oldest = set
		}
	}
	if oldest == nil {
		return 0, 0
	}
	count, size := 0, 0
	for key, trace := range e.trace {
		if trace.set == oldest {
			delete(e.trace, key)
			if trace.text != "" {
				count++
				size += len(trace.text)
				trace.text = ""
			}
		}
	}
	return count, size
}

// reasoningEffortExtension is the request extension that names an
// OpenAI-compatible reasoning effort.
const reasoningEffortExtension = "openai/reasoning_effort"

// withoutReasoning is req asking for no reasoning, for the one further
// attempt a reasoning-only reply gets (INF-Q8). A thinking model given a
// small output limit spends it all reasoning; asked with reasoning_effort
// none, a provider that supports that effort can turn thinking off and answer
// within the same limit. Only a host on
// this machine is asked again: a hosted server bills each attempt. A caller
// that named a reasoning effort keeps its own.
func withoutReasoning(host *router.Host, req wire.Request) (wire.Request, bool) {
	if host == nil || host.Hosted {
		return req, false
	}
	if _, named := req.Extensions[reasoningEffortExtension]; named {
		return req, false
	}
	extensions := make(map[string]string, len(req.Extensions)+1)
	for key, value := range req.Extensions {
		extensions[key] = value
	}
	extensions[reasoningEffortExtension] = "none"
	req.Extensions = extensions
	return req, true
}

// addUsage is the usage of two attempts of one reply.
func addUsage(a, b wire.Usage) wire.Usage {
	return wire.Usage{Input: a.Input + b.Input, Output: a.Output + b.Output, Cached: a.Cached + b.Cached}
}

// addCost is the spend of two attempts of one reply; nil when neither
// reported one, and the reported one when only one did or their currencies
// differ.
func addCost(a, b *wire.Cost) *wire.Cost {
	switch {
	case a == nil:
		return b
	case b == nil || a.Currency != b.Currency:
		return a
	}
	return &wire.Cost{Micros: a.Micros + b.Micros, Currency: a.Currency}
}

// addChatUsage is the chat@3 usage of two attempts of one reply: each count
// either attempt reported, summed.
func addChatUsage(a, b wire.ChatUsage) wire.ChatUsage {
	add := func(x, y *int64) *int64 {
		if x == nil {
			return y
		}
		if y == nil {
			return x
		}
		sum := *x + *y
		return &sum
	}
	return wire.ChatUsage{Input: add(a.Input, b.Input), Output: add(a.Output, b.Output), CacheRead: add(a.CacheRead, b.CacheRead),
		CacheWrite: add(a.CacheWrite, b.CacheWrite), Reasoning: add(a.Reasoning, b.Reasoning)}
}
