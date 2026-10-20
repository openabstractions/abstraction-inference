package inference

import (
	"context"
	"errors"
	"log/slog"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

type chatActivation struct {
	offered bool
	wait    func(context.Context) error
	recheck func(context.Context) (identity.Process, error)
}

func (a *chatActivation) available() bool {
	return a != nil && a.wait != nil && a.recheck != nil
}

// The trusted runtime may offer a passive snapshot during the existing
// selected-host decision. Only the accepted operation calls the continuation.
type chatActivationOfferContext struct {
	chatRightsDecisionContext
	host       *router.Host
	activation *chatActivation
}

func (c chatActivationOfferContext) OfferChatActivation(offer func(context.Context, *router.Host) (func(context.Context) error, func(context.Context) (identity.Process, error))) {
	if !c.activation.offered && offer != nil {
		c.activation.offered = true
		c.activation.wait, c.activation.recheck = offer(c, c.host)
	}
}

func (a *chatActivation) transport(ctx context.Context, host *router.Host) (*listen.FrameClient, string) {
	process, err := a.recheck(ctx)
	if err != nil {
		return nil, chatActivationReason(err)
	}
	client, ok := host.NativeTransport()
	if !ok || client.Server == nil || process.PID <= 0 || process.StartTime.IsZero() && process.Generation == 0 || process.Recycled {
		return nil, "activation:unavailable"
	}
	server := *client.Server
	if expected := server.Process; expected != nil {
		if err := identity.SameProcessInstance(process, *expected); err != nil {
			slog.Warn("native chat activation: server process instance changed", "error", err)
			return nil, "invalid"
		}
	}
	server.Process = &process
	client.Server = &server
	return &client, ""
}

// checkTransport checks the runtime's generation and held image again after
// standing. The existing pinned process must still match that occurrence.
func (a *chatActivation) checkTransport(ctx context.Context, client *listen.FrameClient) string {
	process, err := a.recheck(ctx)
	if err != nil {
		return chatActivationReason(err)
	}
	if err := identity.SameProcessInstance(process, *client.Server.Process); err != nil {
		slog.Warn("native chat activation: server process instance changed", "error", err)
		return "invalid"
	}
	return ""
}

func chatActivationReason(err error) string {
	var failure interface {
		error
		ChatActivationFailure() string
	}
	if errors.As(err, &failure) {
		if reason := failure.ChatActivationFailure(); reason != "" {
			return reason
		}
	}
	return "activation:unavailable"
}

// Only the continuation's supervisor may publish the activating transition.
// The caller evidence and Rights waits publish authorizing independently.
func (op *operation) chatWaiting(phase wire.ChatProgressPhase) {
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.stopReason != "" || op.ended || op.chat3.waitPhase == phase {
		return
	}
	op.chat3.waitPhase = phase
	op.appendChat3Locked(wire.ChatEvent{Kind: wire.ChatEventKindProgress, Progress: &wire.ChatProgress{Phase: phase}})
}
