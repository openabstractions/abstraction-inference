package inference

import (
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// reportedOutputLimit is the output token limit the model's listing or its
// engine package states on host, 0 when neither states one.
func (p *Provider) reportedOutputLimit(host *router.Host, model string) int64 {
	if host == nil {
		return 0
	}
	if p != nil && p.cfg.Router != nil {
		families, _ := p.cfg.Router.CommittedModels()
		for _, family := range families {
			for _, alias := range family.Names {
				if alias.Host == host.Name && alias.Name == model && alias.OutputLength > 0 {
					return alias.OutputLength
				}
			}
		}
	}
	if limit := host.OutputLimits[model]; limit > 0 {
		return limit
	}
	return 0
}

// reportedOutputApplies reports whether the wire sends an output limit the
// model states. A native or remote host applies its own.
func reportedOutputApplies(host *router.Host) bool {
	return host != nil && (host.Wire == "" || host.Wire == router.WireOpenAICompatible || host.Wire == router.WireAnthropicMessages)
}

// chatOutputRequest adds the model's reported output limit to a chat request
// that leaves max_output unset.
func (p *Provider) chatOutputRequest(host *router.Host, model string, req wire.Request) wire.Request {
	if !reportedOutputApplies(host) || req.Options != nil && req.Options.MaxOutput > 0 {
		return req
	}
	limit := p.reportedOutputLimit(host, model)
	if limit <= 0 {
		return req
	}
	options := wire.Options{}
	if req.Options != nil {
		options = *req.Options
	}
	options.MaxOutput = limit
	req.Options = &options
	return req
}

// chat3OutputOptions adds the model's reported output limit to chat@3 options
// that leave max_output unset.
func (p *Provider) chat3OutputOptions(host *router.Host, model string, options *wire.ChatOptionsV4) *wire.ChatOptionsV4 {
	if !reportedOutputApplies(host) || options != nil && options.MaxOutput > 0 {
		return options
	}
	limit := p.reportedOutputLimit(host, model)
	if limit <= 0 {
		return options
	}
	effective := wire.ChatOptionsV4{}
	if options != nil {
		effective = *options
	}
	effective.MaxOutput = limit
	return &effective
}
