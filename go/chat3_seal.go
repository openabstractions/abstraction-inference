package inference

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

const chat3SealBytes = 512 << 10

// chat3SealBuilder bounds the whole replay material while its provider emits
// fragments. Public text has its independent event path. Once omitted, no
// prefix is retained or exposed as a seal (Architect Codex 260).
type chat3SealBuilder struct {
	origin  string
	fields  map[string][]byte
	size    int
	omitted *wire.SealOmission
}

func (s *chat3SealBuilder) omit(reason wire.SealOmission) {
	s.fields, s.size, s.omitted = nil, 0, &reason
}

func (s *chat3SealBuilder) append(origin, field string, b []byte) {
	if s.omitted != nil {
		return
	}
	if len(origin) > 256 {
		s.omit(wire.SealOmissionEncodedSize)
		return
	}
	valid := origin != "" && utf8.ValidString(origin)
	for _, c := range origin {
		valid = valid && c > 31 && (c < 127 || c > 159)
	}
	if !valid || s.origin != "" && s.origin != origin {
		s.omit(wire.SealOmissionIncompatibleOrigin)
		return
	}
	s.origin = origin
	allowed := origin == router.WireOpenAICompatible && field == "reasoning_content" ||
		origin == router.WireAnthropicMessages && (field == "thinking" || field == "signature" || field == "data")
	if !allowed {
		s.omit(wire.SealOmissionIncompatibleOrigin)
		return
	}
	if len(b) > chat3SealBytes-s.size {
		s.omit(wire.SealOmissionEncodedSize)
		return
	}
	if s.fields == nil {
		s.fields = map[string][]byte{}
	}
	s.fields[field] = append(s.fields[field], b...)
	s.size += len(b)
}

func (s *chat3SealBuilder) finish() (*wire.ReasoningSeal, *wire.SealOmission) {
	if s.omitted != nil || s.fields == nil {
		return nil, s.omitted
	}
	var b []byte
	switch s.origin {
	case router.WireOpenAICompatible:
		b = s.fields["reasoning_content"]
	case router.WireAnthropicMessages:
		var block map[string]string
		if data, present := s.fields["data"]; present {
			block = map[string]string{"type": "redacted_thinking", "data": string(data)}
		} else if signature, present := s.fields["signature"]; present {
			block = map[string]string{"type": "thinking", "thinking": string(s.fields["thinking"]), "signature": string(signature)}
		} else {
			// A public thinking block with no replay signature provides no seal.
			return nil, nil
		}
		b = anthropicSealBlock(block)
	}
	if len(b) > chat3SealBytes {
		s.omit(wire.SealOmissionEncodedSize)
		return nil, s.omitted
	}
	return &wire.ReasoningSeal{Origin: s.origin, Bytes: append([]byte{}, b...)}, nil
}

// anthropicSealBlock encodes an Anthropic reasoning block from its fields.
// String values always encode; the whole wrapper belongs to this wire
// adapter, and remains opaque in clients and relays.
func anthropicSealBlock(block map[string]string) []byte {
	//unchecked: a map of string keys and values cannot fail JSON encoding
	b, _ := json.Marshal(block)
	return b
}

// anthropicSeal decodes an Anthropic-wire seal strictly, as one of the wire's
// two reasoning blocks: {type:"thinking", thinking, signature} or
// {type:"redacted_thinking", data}. Each member is a string named once, and no
// other member is present. It answers the block encoded again from the decoded
// fields as chat3SealBuilder writes it, so an upstream receives the wire's own
// shape and never the bytes as a client sent them. Anthropic's is the one wire
// whose seals are JSON; an OpenAI-compatible seal is the reasoning text itself.
func anthropicSeal(b []byte) ([]byte, bool) {
	d := json.NewDecoder(bytes.NewReader(b))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return nil, false
	}
	fields := map[string]string{}
	for d.More() {
		t, err := d.Token()
		key, ok := t.(string)
		if err != nil || !ok {
			return nil, false
		}
		if _, twice := fields[key]; twice {
			return nil, false
		}
		t, err = d.Token()
		value, ok := t.(string)
		if err != nil || !ok {
			return nil, false
		}
		fields[key] = value
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') {
		return nil, false
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	var members []string
	switch fields["type"] {
	case "thinking":
		members = []string{"type", "thinking", "signature"}
	case "redacted_thinking":
		members = []string{"type", "data"}
	default:
		return nil, false
	}
	if len(fields) != len(members) {
		return nil, false
	}
	for _, member := range members {
		if _, ok := fields[member]; !ok {
			return nil, false
		}
	}
	return anthropicSealBlock(fields), true
}
