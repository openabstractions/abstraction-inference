package service

import (
	"context"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// OllamaOperator serves operator@1 Ollama and SetOllama (inference ruling 39)
// beside Operator, without changing custom Operator hosts. A host whose
// Operator does not implement it reads unavailable.
type OllamaOperator interface {
	Ollama(ctx context.Context, caller inference.Subject) wire.OllamaState
	SetOllama(ctx context.Context, caller inference.Subject, expectedRevision string, standardPort bool, extensionOrigins []string) wire.OllamaChange
}

func (r *operatorReceiver) Ollama() (wire.OllamaState, error) {
	owner, ok := r.host.Operator.(OllamaOperator)
	if !ok {
		return wire.OllamaState{Outcome: wire.ListOutcomeUnavailable, ExtensionOrigins: []string{}}, nil
	}
	state := owner.Ollama(r.ctx, r.caller())
	if state.ExtensionOrigins == nil {
		state.ExtensionOrigins = []string{}
	}
	return state, nil
}

func (r *operatorReceiver) SetOllama(expectedRevision string, standardPort bool, extensionOrigins []string) (wire.OllamaChange, error) {
	owner, ok := r.host.Operator.(OllamaOperator)
	if !ok {
		return wire.OllamaChange{Outcome: wire.EditOutcomeUnavailable}, nil
	}
	return owner.SetOllama(r.ctx, r.caller(), expectedRevision, standardPort, extensionOrigins), nil
}
