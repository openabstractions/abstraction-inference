package client

import (
	"context"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

type ProgramBudget = wire.ProgramBudget
type ProgramBudgetEntry = wire.ProgramBudgetEntry
type ProgramBudgetPage = wire.ProgramBudgetPage
type ProgramBudgetChange = wire.ProgramBudgetChange
type ProgramBudgetResult = wire.ProgramBudgetResult
type ProgramBudgetReadOutcome = wire.ProgramBudgetReadOutcome
type ProgramBudgetEditOutcome = wire.ProgramBudgetEditOutcome

const (
	ProgramBudgetReadOutcomePage        = wire.ProgramBudgetReadOutcomePage
	ProgramBudgetReadOutcomeInvalid     = wire.ProgramBudgetReadOutcomeInvalid
	ProgramBudgetReadOutcomeForbidden   = wire.ProgramBudgetReadOutcomeForbidden
	ProgramBudgetReadOutcomeUnavailable = wire.ProgramBudgetReadOutcomeUnavailable
	ProgramBudgetReadOutcomeUnsupported = wire.ProgramBudgetReadOutcomeUnsupported
	ProgramBudgetEditOutcomeApplied     = wire.ProgramBudgetEditOutcomeApplied
	ProgramBudgetEditOutcomeConflict    = wire.ProgramBudgetEditOutcomeConflict
	ProgramBudgetEditOutcomeInvalid     = wire.ProgramBudgetEditOutcomeInvalid
	ProgramBudgetEditOutcomeForbidden   = wire.ProgramBudgetEditOutcomeForbidden
	ProgramBudgetEditOutcomeUnavailable = wire.ProgramBudgetEditOutcomeUnavailable
	ProgramBudgetEditOutcomeUnsupported = wire.ProgramBudgetEditOutcomeUnsupported
)

func ProgramBudgetReadOutcomeValues() []ProgramBudgetReadOutcome {
	return wire.ProgramBudgetReadOutcomeValues()
}
func ProgramBudgetEditOutcomeValues() []ProgramBudgetEditOutcome {
	return wire.ProgramBudgetEditOutcomeValues()
}

func (o *Operator) ProgramBudgets(ctx context.Context, credential string) (ProgramBudgetPage, error) {
	c, err := o.client(ctx)
	if err != nil {
		return ProgramBudgetPage{}, err
	}
	return c.ProgramBudgets(credential)
}
func (o *Operator) SetProgramBudget(ctx context.Context, request ProgramBudgetChange) (ProgramBudgetResult, error) {
	c, err := o.client(ctx)
	if err != nil {
		return ProgramBudgetResult{}, err
	}
	return c.SetProgramBudget(request)
}
