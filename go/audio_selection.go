package inference

import (
	"context"
	"slices"
	"unicode"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// transcription@1 and speech@1 StartByPolicy (architect ruling 2026-11-28,
// adopters-declared-only, ruling 3 and its audio amendment): the caller names
// its profile's generic policy or a declared chooser. The service resolves
// that policy as chat@2's Target does and admits the chosen route through Start.

// hostDefaultVoice stands in for an empty voice while validateSpeech checks
// a request whose route asks the host for its default voice.
const hostDefaultVoice = "default"

// selectedOrPicked is the route a policy chose, or the router's pick for an
// explicit model when selected is nil.
func (p *Provider) selectedOrPicked(ctx context.Context, selected *selectedRoute, model string, guarantees []string, credential, profile string) (*router.Host, string, string) {
	if selected == nil {
		return p.pick(ctx, model, guarantees, credential, profile)
	}
	if selected.host == nil || selected.bindingID != selected.host.BindingID || !p.selectedHostCurrent(selected.host) {
		return nil, "", "selection:provider_stale"
	}
	return selected.host, selected.model, ""
}

// policyPick is the route a declared policy chose with the candidate that
// chose it, or the refusal with the candidate last tried and its note.
type policyPick struct {
	candidate wire.SelectionCandidateV2
	route     *selectedRoute
	outcome   wire.StartOutcome
	reason    string
	tried     string
	note      selectionNote
}

// validPolicyName is a selection_policy of 1..64 bytes without control
// characters.
func validPolicyName(name string) bool {
	return name != "" && len(name) <= 64 && !containsControl(name)
}

func containsControl(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

// pickByPolicy resolves the caller's generic policy for the profile or a
// chooser of that modality in its kept declaration. It picks a route as
// chat@2 does: a later candidate is tried only after the earlier one's hosts
// are known transport-unavailable.
func (p *Provider) pickByPolicy(ctx context.Context, subject Subject, profile, name string) policyPick {
	unavailable := policyPick{outcome: wire.StartOutcomeUnavailable, reason: "selection:unavailable"}
	if p.cfg.ResolveSelectionV2 == nil || ctx.Err() != nil {
		return unavailable
	}
	generic := profile == router.ProfileTranscription && name == "oa-transcription-default" ||
		profile == router.ProfileSpeech && name == "oa-speech-default"
	if !generic {
		if p.cfg.DeclaredChooser == nil {
			return unavailable
		}
		declared, err := p.cfg.DeclaredChooser(ctx, subject, name, profile)
		if err != nil || ctx.Err() != nil {
			p.report(err)
			return unavailable
		}
		if !declared {
			return policyPick{outcome: wire.StartOutcomeInvalid, reason: "selection:undeclared"}
		}
	}
	policy, found, err := p.resolveSelection(ctx, subject, name)
	if err != nil || ctx.Err() != nil {
		return unavailable
	}
	if !found {
		return policyPick{outcome: wire.StartOutcomeNoHost, reason: "selection:unknown"}
	}
	if policy.Name != name || len(policy.Candidates) < 1 || len(policy.Candidates) > 8 {
		return policyPick{outcome: wire.StartOutcomeUnavailable, reason: "selection:invalid"}
	}
	preferred := selectionNote{preferred: policy.Candidates[0].Model}
	var last selectionNote
	for i, candidate := range policy.Candidates {
		refused := func(outcome wire.StartOutcome, reason string, note selectionNote) policyPick {
			return policyPick{outcome: outcome, reason: reason, tried: candidate.Model, note: note}
		}
		if ctx.Err() != nil {
			return refused(wire.StartOutcomeUnavailable, "selection:unavailable", last)
		}
		if !validSelectionCandidate(candidate) {
			return refused(wire.StartOutcomeUnavailable, "selection:invalid", last)
		}
		host, model, routeReason, down := p.pickCandidate(ctx, candidate, profile, i == 0)
		if ctx.Err() != nil {
			return refused(wire.StartOutcomeUnavailable, "selection:unavailable", last)
		}
		note := preferred.candidate(i, host, down)
		if host == nil {
			if len(down) != 0 && i+1 < len(policy.Candidates) {
				preferred = note
				// A refusal before picking the next candidate is already a fallback.
				last = note.candidate(i+1, nil, nil)
				continue
			}
			return refused(wire.StartOutcomeNoHost, routeReason, note)
		}
		return policyPick{candidate: candidate, route: &selectedRoute{host: host, model: model, bindingID: host.BindingID, note: note}, tried: candidate.Model, note: note}
	}
	return policyPick{outcome: wire.StartOutcomeNoHost, reason: "selection:no_route", note: last}
}

// candidateRestriction is the guarantee and credential a policy candidate
// gives the request: hosted_allowed with its credential, or local_only.
func candidateRestriction(candidate wire.SelectionCandidateV2) ([]wire.RequestGuarantee, string) {
	if candidate.Placement == wire.CandidatePlacementHosted {
		return []wire.RequestGuarantee{wire.RequestGuaranteeHostedAllowed}, candidate.Credential
	}
	return []wire.RequestGuarantee{wire.RequestGuaranteeLocalOnly}, ""
}

// StartTranscriptionByPolicy is transcription@1 StartByPolicy: request.model
// is empty and the model comes from selection for the caller's policy.
// Admission then follows Start's order.
func (p *Provider) StartTranscriptionByPolicy(ctx context.Context, subject Subject, policy string, req wire.TranscriptionRequest) wire.Admission {
	if subject.Account == "" || subject.Program == "" {
		return refusal(wire.StartOutcomeForbidden, "caller")
	}
	var tried string
	var last selectionNote
	refuse := func(outcome wire.StartOutcome, reason string) wire.Admission {
		p.recordSelectionRefusal(ctx, subject, router.ProfileTranscription, tried, last, outcome, reason)
		return refusal(outcome, reason)
	}
	if req.Model != "" {
		return refuse(wire.StartOutcomeInvalid, "model")
	}
	if !validPolicyName(policy) {
		return refuse(wire.StartOutcomeInvalid, "selection_policy")
	}
	ctx, reason := callerGuarantees(ctx, req.Guarantees, nil, req.Credential)
	if req.Credential != "" || reason != "" {
		return refuse(wire.StartOutcomeInvalid, "selection:override")
	}
	check := req
	check.Model = "selection-validation"
	if reason := validateTranscription(check); reason != "" {
		return refuse(wire.StartOutcomeInvalid, reason)
	}
	selectionCtx, cancel := context.WithTimeout(ctx, selectionBudget)
	defer cancel()
	pick := p.pickByPolicy(selectionCtx, subject, router.ProfileTranscription, policy)
	tried, last = pick.tried, pick.note
	if pick.route == nil {
		return refuse(pick.outcome, pick.reason)
	}
	req.Model = pick.candidate.Model
	req.Guarantees, req.Credential = candidateRestriction(pick.candidate)
	// Selection has its own bound; admission runs under the caller's context.
	return p.startTranscription(ctx, subject, req, pick.route)
}

// StartSpeechByPolicy is speech@1 StartByPolicy. An empty voice takes the
// chosen alias's first listed voice, or the host's default when the alias
// lists none; a voice missing from the alias's listed voices refuses
// invalid with reason voice.
func (p *Provider) StartSpeechByPolicy(ctx context.Context, subject Subject, policy string, req wire.SpeechRequest) wire.Admission {
	if subject.Account == "" || subject.Program == "" {
		return refusal(wire.StartOutcomeForbidden, "caller")
	}
	var tried string
	var last selectionNote
	refuse := func(outcome wire.StartOutcome, reason string) wire.Admission {
		p.recordSelectionRefusal(ctx, subject, router.ProfileSpeech, tried, last, outcome, reason)
		return refusal(outcome, reason)
	}
	if req.Model != "" {
		return refuse(wire.StartOutcomeInvalid, "model")
	}
	if !validPolicyName(policy) {
		return refuse(wire.StartOutcomeInvalid, "selection_policy")
	}
	ctx, reason := callerGuarantees(ctx, req.Guarantees, nil, req.Credential)
	if req.Credential != "" || reason != "" {
		return refuse(wire.StartOutcomeInvalid, "selection:override")
	}
	check := req
	check.Model = "selection-validation"
	if check.Voice == "" {
		check.Voice = hostDefaultVoice
	}
	if _, reason := validateSpeech(check); reason != "" {
		return refuse(wire.StartOutcomeInvalid, reason)
	}
	selectionCtx, cancel := context.WithTimeout(ctx, selectionBudget)
	defer cancel()
	pick := p.pickByPolicy(selectionCtx, subject, router.ProfileSpeech, policy)
	tried, last = pick.tried, pick.note
	if pick.route == nil {
		return refuse(pick.outcome, pick.reason)
	}
	var voices []router.Voice
	if c := p.cfg.Router.AliasCapabilities(pick.route.host.Name, pick.route.model); c != nil {
		voices = c.Voices
	}
	switch {
	case req.Voice == "" && len(voices) > 0:
		req.Voice = voices[0].ID
	case req.Voice == "":
		pick.route.hostVoice = true
	case len(voices) > 0 && !slices.ContainsFunc(voices, func(v router.Voice) bool { return v.ID == req.Voice }):
		return refuse(wire.StartOutcomeInvalid, "voice")
	}
	req.Model = pick.candidate.Model
	req.Guarantees, req.Credential = candidateRestriction(pick.candidate)
	// Selection has its own bound; admission runs under the caller's context.
	return p.startSpeech(ctx, subject, req, pick.route)
}
