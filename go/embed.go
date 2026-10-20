package inference

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	rightsclient "github.com/openabstractions/abstraction-rights/go/client"
	"github.com/openabstractions/abstraction-rights/go/service/enforce"
	"io"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// EmbedContract is the embeddings profile this provider serves.
const EmbedContract = "abstraction.inference/embed@1"

// Bounds of one embed@1 call, both the reply frame's.
// MaxEmbedValues is the float32 count whose base64 still fits one reply
// frame with its envelope; a vector is at most that wide, and a call has at
// most that many inputs, each answered by a vector of one value or more. The
// texts' own lengths are the model's to take: a text past its context is the
// host's overflow.
const (
	MaxEmbedValues     = 131072
	MaxEmbedDimensions = MaxEmbedValues
	// embedReplyBytes bounds an upstream reply body read.
	embedReplyBytes = 32 << 20
)

// validateEmbed returns the reason an embed request is invalid, or "".
func validateEmbed(req wire.EmbedRequest) string {
	if req.Model == "" || len(req.Model) > 256 {
		return "model"
	}
	if len(req.Inputs) < 1 || len(req.Inputs) > MaxEmbedValues {
		return "inputs"
	}
	for _, in := range req.Inputs {
		if len(in) < 1 {
			return "inputs"
		}
	}
	if req.Dimensions < 0 || req.Dimensions > MaxEmbedDimensions {
		return "dimensions"
	}
	shape := validate(wire.Request{Model: req.Model, Messages: []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{{Kind: wire.PartKindText, Text: "-"}}}},
		Extensions: req.Extensions, Guarantees: req.Guarantees, Credential: req.Credential})
	return shape
}

// Embed computes embeddings for subject in one bounded call, admitting it in
// the contract's order for profile embed. Nothing leaves the service before
// every check passes.
func (p *Provider) Embed(ctx context.Context, subject Subject, req wire.EmbedRequest) wire.Embeddings {
	started := p.cfg.Now()
	via := routeOf(ctx)
	extensions := separateExtensions(ctx, req.Extensions, nil)
	via.claim = extensions.claim
	var host *router.Host
	model, credential := "", ""
	finish := func(e wire.Embeddings) wire.Embeddings {
		if e.Outcome != wire.EmbedOutcomeCompleted {
			e.Vectors, e.Dimensions, e.Usage, e.Cost = nil, 0, wire.Usage{}, nil
		}
		if e.Vectors == nil {
			e.Vectors = []string{}
		}
		r := Record{Profile: router.ProfileEmbed, Route: via.name, Rung: via.rung, Account: subject.Account, Program: subject.Program,
			Model: req.Model, Family: familyOf(req.Model), Credential: req.Credential, Outcome: e.Outcome.String(), Reason: e.Reason,
			TokensIn: e.Usage.Input, WallMS: p.cfg.Now().Sub(started).Milliseconds(), Domain: via.domain, Claim: via.claim}
		if host != nil {
			r.Host, r.Model, r.Placement = host.Name, model, servedPlace(host)
			r.setupOf(host)
			if host.Wire == router.WireRemote {
				r.Domain = host.Domain
			}
		}
		if p.cfg.Ceilings != nil && req.Credential != "" {
			r.Ceiling = p.cfg.Ceilings.State(req.Credential)
		}
		p.record(r)
		return e
	}
	refuse := func(outcome wire.EmbedOutcome, reason string) wire.Embeddings {
		return finish(wire.Embeddings{Outcome: outcome, Reason: reason})
	}
	if subject.Account == "" || subject.Program == "" {
		return refuse(wire.EmbedOutcomeForbidden, "caller")
	}
	if reason := validateEmbed(req); reason != "" {
		return refuse(wire.EmbedOutcomeInvalid, reason)
	}
	req.Extensions = extensions.vendor
	var reason string
	host, model, reason = p.pick(ctx, req.Model, requestGuaranteeWords(req.Guarantees), req.Credential, router.ProfileEmbed)
	if host == nil {
		return refuse(wire.EmbedOutcomeNoHost, reason)
	}
	upstream, reason := p.admittedHTTP(ctx, host, false)
	if reason != "" {
		return refuse(wire.EmbedOutcomeNoHost, reason)
	}
	remote := host.Wire == router.WireRemote
	native := host.Wire == router.WireNative
	address := ""
	if !remote && !native {
		if host.Wire == "" || host.Wire == router.WireOpenAICompatible {
			address = host.EmbedURL()
		}
		if address == "" {
			return refuse(wire.EmbedOutcomeUnsupportedFeature, "wire:"+host.Wire)
		}
	}
	word, err := p.decideSelectedHost(ctx, subject, host)
	if err != nil || ctx.Err() != nil {
		p.report(err)
		return refuse(wire.EmbedOutcomeUnavailable, "rights:unavailable")
	}
	outcome, _ := rightsclient.ParseDecisionOutcome(word)
	switch {
	case outcome == rightsclient.DecisionOutcomePermitted:
	case enforce.Evaluated(outcome):
		return refuse(wire.EmbedOutcomeNotPermitted, "rights:"+word)
	default:
		return refuse(wire.EmbedOutcomeUnavailable, "rights:unavailable")
	}
	if host.Hosted {
		credential = host.Credential
	}
	if credential != "" && p.cfg.Ceilings != nil && !remote {
		if reason := p.cfg.Ceilings.budgetRefusal(credential, subject, host); reason != "" {
			return refuse(wire.EmbedOutcomeBudgetExceeded, reason)
		}
	}
	var headers map[string]string
	if !remote && !native && credential != "" {
		var outcome string
		headers, outcome = p.cfg.Apply(ctx, subject, EmbedContract, credential, router.Target(host.Base))
		switch outcome {
		case "applied":
		case "unavailable", "":
			return refuse(wire.EmbedOutcomeUnavailable, "credential:unavailable:"+credential)
		default:
			return refuse(wire.EmbedOutcomeNotPermitted, "credential:"+outcome+":"+credential)
		}
	}
	activity, admissionOutcome, admitReason := p.admitModel(ctx, host, router.ProfileEmbed, model, subject, credential, nil)
	if admissionOutcome != wire.StartOutcomeAccepted {
		clear(headers)
		outcome := wire.EmbedOutcomeUnavailable
		if admissionOutcome == wire.StartOutcomeNotPermitted {
			outcome = wire.EmbedOutcomeNotPermitted
		}
		return refuse(outcome, admitReason)
	}
	defer p.releaseModelActivity(activity)
	var result wire.Embeddings
	switch {
	case remote:
		result = embedRemote(ctx, host, model, req, subject)
	case native:
		result = nativeEmbed(ctx, host, model, req, subject)
	default:
		result = embedOpenAI(ctx, upstream, address, model, req, headers)
		clear(headers)
	}
	if credential != "" && p.cfg.Ceilings != nil && !remote {
		var micros int64
		if result.Cost != nil {
			micros = result.Cost.Micros
		}
		if err := p.cfg.Ceilings.addModalitiesForSubject(credential, subject, result.Usage.Input, micros, 0, 0, 0, result.Cost != nil); err != nil {
			p.report(err)
		}
	}
	result.Host, result.Model = host.Name, model
	return finish(result)
}

func embedFailed(outcome wire.EmbedOutcome, reason string) wire.Embeddings {
	return wire.Embeddings{Outcome: outcome, Reason: reason}
}

// embedOpenAI sends one OpenAI-compatible embeddings request and reads the
// vectors, as float arrays or as base64 float32, into the contract's form.
func embedOpenAI(ctx context.Context, client *http.Client, address, model string, req wire.EmbedRequest, headers map[string]string) wire.Embeddings {
	body := map[string]any{"model": model, "input": req.Inputs}
	if req.Dimensions > 0 {
		body["dimensions"] = req.Dimensions
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return embedFailed(wire.EmbedOutcomeInvalid, "upstream:encoding")
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(raw))
	if err != nil {
		return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:address")
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	for k, v := range headers {
		httpReq.Header.Set(k, v)
	}
	resp, err := credentialRequestClient(client, headers).Do(httpReq)
	if err != nil {
		if ctx.Err() != nil {
			return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:cancelled")
		}
		return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:unreachable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		//unchecked: best-effort drain for connection reuse; the outcome is already decided by the status code below
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
		outcome := wire.EmbedOutcomeRefused
		switch {
		case resp.StatusCode == http.StatusRequestEntityTooLarge:
			// The texts are larger than the host takes in one call.
			return embedFailed(wire.EmbedOutcomeInvalid, imageTooLarge)
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			outcome = wire.EmbedOutcomeUnavailable
		}
		return embedFailed(outcome, "upstream:"+strconv.Itoa(resp.StatusCode))
	}
	var reply struct {
		Data []struct {
			Index     int             `json:"index"`
			Embedding json.RawMessage `json:"embedding"`
		} `json:"data"`
		Usage struct {
			PromptTokens int64 `json:"prompt_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, embedReplyBytes)).Decode(&reply); err != nil {
		return embedFailed(wire.EmbedOutcomeUnavailable, cmp.Or(readCause(err), "upstream:malformed"))
	}
	if len(reply.Data) != len(req.Inputs) {
		return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:malformed")
	}
	sort.SliceStable(reply.Data, func(i, j int) bool { return reply.Data[i].Index < reply.Data[j].Index })
	out := wire.Embeddings{Outcome: wire.EmbedOutcomeCompleted, Vectors: make([]string, len(reply.Data)), Usage: wire.Usage{Input: reply.Usage.PromptTokens}}
	total := int64(0)
	for i, d := range reply.Data {
		if d.Index != i {
			return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:malformed")
		}
		packed, ok := float32Vector(d.Embedding)
		if !ok {
			return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:malformed")
		}
		n := int64(len(packed) / 4)
		if i == 0 {
			out.Dimensions = n
		}
		if n < 1 || n != out.Dimensions {
			return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:malformed")
		}
		if total += n; total > MaxEmbedValues {
			return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:too_large")
		}
		out.Vectors[i] = base64.StdEncoding.EncodeToString(packed)
	}
	if req.Dimensions > 0 && out.Dimensions != req.Dimensions {
		return embedFailed(wire.EmbedOutcomeUnavailable, "upstream:dimensions")
	}
	return out
}

// float32Vector packs an OpenAI embedding, a JSON array of numbers or a base64
// string of little-endian float32 values, as little-endian float32 bytes.
func float32Vector(raw json.RawMessage) ([]byte, bool) {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		packed, err := base64.StdEncoding.DecodeString(text)
		return packed, err == nil && len(packed) > 0 && len(packed)%4 == 0
	}
	var values []float64
	if json.Unmarshal(raw, &values) != nil || len(values) == 0 {
		return nil, false
	}
	packed := make([]byte, 4*len(values))
	for i, v := range values {
		binary.LittleEndian.PutUint32(packed[4*i:], math.Float32bits(float32(v)))
	}
	return packed, true
}

// embedRemote delegates the call to another runtime over the remote transport.
// The request travels unchanged except for the chosen model name and the claim
// of the program that asked; the remote applies its own credential.
func embedRemote(ctx context.Context, host *router.Host, model string, req wire.EmbedRequest, subject Subject) wire.Embeddings {
	transport, ok := host.RemoteTransport()
	if !ok {
		return embedFailed(wire.EmbedOutcomeUnavailable, "remote:transport")
	}
	forwarded := req
	forwarded.Model = model
	forwarded.Extensions, _ = forwardedRemoteExtensions(req.Extensions, nil, subject.Program)
	client := wire.NewEmbedderClient(transport.WithContext(ctx))
	var result wire.Embeddings
	var err error
	if batches := embedBatches(forwarded); len(batches) > 1 {
		result, err = embedInBatches(client, forwarded, batches)
	} else {
		result, err = client.Embed(forwarded)
	}
	if err != nil {
		return embedFailed(wire.EmbedOutcomeUnavailable, remoteRequestReason(err))
	}
	if result.Outcome != wire.EmbedOutcomeCompleted {
		outcome := result.Outcome
		if !outcome.Known() {
			outcome = wire.EmbedOutcomeUnavailable
		}
		return embedFailed(outcome, "remote:"+result.Reason)
	}
	return result
}

// nativeEmbed delegates embed@1 to a declared local provider's own OA
// endpoint over the identity-bound native transport, mirroring nativeChat's
// dispatch to the same downstream: the request travels with the chosen model
// name and its vendor extensions, the downstream observes this service as its
// caller, and the claim names subject, the bound original caller.
func nativeEmbed(ctx context.Context, host *router.Host, model string, req wire.EmbedRequest, subject Subject) wire.Embeddings {
	transport, ok := host.NativeTransport()
	if !ok {
		return embedFailed(wire.EmbedOutcomeUnavailable, "native:transport")
	}
	forwarded := req
	forwarded.Model = model
	forwarded.Extensions, _ = forwardedNativeExtensions(req.Extensions, nil, subject.Program)
	result, err := wire.NewEmbedderClient(transport.WithContext(ctx)).Embed(forwarded)
	if err != nil {
		return embedFailed(wire.EmbedOutcomeUnavailable, "native:unreachable")
	}
	if result.Outcome != wire.EmbedOutcomeCompleted {
		outcome := result.Outcome
		if !outcome.Known() {
			outcome = wire.EmbedOutcomeUnavailable
		}
		return embedFailed(outcome, "native:"+result.Reason)
	}
	return result
}

// embedBatches cuts a request's inputs into runs whose request each fits one
// frame, in input order. An input too large for a frame alone travels alone.
func embedBatches(req wire.EmbedRequest) [][]string {
	whole := req
	if embedSize(whole) <= relayFrame {
		return [][]string{req.Inputs}
	}
	var batches [][]string
	var current []string
	for _, input := range req.Inputs {
		next := req
		next.Inputs = append(slices.Clone(current), input)
		if len(current) > 0 && embedSize(next) > relayFrame {
			batches = append(batches, current)
			current = nil
		}
		current = append(current, input)
	}
	if len(current) > 0 {
		batches = append(batches, current)
	}
	return batches
}

func embedSize(req wire.EmbedRequest) (n int) {
	defer func() {
		if recover() != nil {
			n = relayFrame + 1
		}
	}()
	return len(wire.EncodeEmbedRequestAt(&req, 0))
}

// embedInBatches embeds each batch in order and joins the vectors, usage and
// cost into one reply. The first batch that does not complete answers for all.
func embedInBatches(client *wire.EmbedderClient, req wire.EmbedRequest, batches [][]string) (wire.Embeddings, error) {
	var joined wire.Embeddings
	for i, inputs := range batches {
		one := req
		one.Inputs = inputs
		result, err := client.Embed(one)
		if err != nil || result.Outcome != wire.EmbedOutcomeCompleted {
			return result, err
		}
		if i == 0 {
			joined = result
			joined.Vectors = slices.Clone(result.Vectors)
			continue
		}
		if result.Dimensions != joined.Dimensions {
			return wire.Embeddings{Outcome: wire.EmbedOutcomeUnavailable, Reason: "batches:dimensions"}, nil
		}
		joined.Vectors = append(joined.Vectors, result.Vectors...)
		joined.Usage.Input += result.Usage.Input
		joined.Usage.Output += result.Usage.Output
		joined.Usage.Cached += result.Usage.Cached
		if result.Cost != nil {
			if joined.Cost == nil {
				joined.Cost = &wire.Cost{Currency: result.Cost.Currency}
			}
			joined.Cost.Micros += result.Cost.Micros
		}
	}
	return joined, nil
}
