package service

import (
	"context"

	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// chatV3Receiver uses the same attested boundary and first-use wait owner.
// Registration stays explicit in host.go; this receiver alone offers no profile.
type chatV3Receiver struct{ *receiver }

type nativeChatFrameContext struct {
	context.Context
	frame *listen.FramedCall
}

func (c nativeChatFrameContext) ChatOperationFrame() *listen.FramedCall { return c.frame }

func (r *chatV3Receiver) chatFrameContext(ctx context.Context) context.Context {
	// ApplicationChatV3's owner is an unbound application service, ordinary
	// or hosted. A leaf, mediated or paired service keeps its own admission
	// boundary.
	if r.host.ApplicationChatV3 && r.call != nil {
		return nativeChatFrameContext{ctx, r.call}
	}
	return ctx
}

func (r *chatV3Receiver) GetHistoryWindow() (wire.ChatHistoryRead, error) {
	return r.host.provider.GetChatHistoryWindow(r.caller()), nil
}

func (r *chatV3Receiver) Start(request wire.RequestV3) (wire.ChatAdmission, error) {
	return r.start(func(ctx context.Context, subject inference.Subject) wire.ChatAdmission {
		return r.host.provider.StartV3(ctx, subject, request)
	})
}

// chatV4Receiver serves chat@4 on the same operations as chat@3: History,
// Observe and Cancel are chat@3's.
type chatV4Receiver struct{ *chatV3Receiver }

func (r *chatV4Receiver) Start(request wire.RequestV4) (wire.ChatAdmission, error) {
	return r.start(func(ctx context.Context, subject inference.Subject) wire.ChatAdmission {
		return r.host.provider.StartV4(ctx, subject, request)
	})
}

func (r *chatV3Receiver) start(start func(context.Context, inference.Subject) wire.ChatAdmission) (wire.ChatAdmission, error) {
	r.host.admission.RLock()
	defer r.host.admission.RUnlock()
	if r.host.retired {
		return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeNoHost, Reason: "binding:retired"}, nil
	}
	subject, rung, peer := r.bound()
	var result wire.ChatAdmission
	err := r.awaitAdmission(subject, rung, peer, func(ctx context.Context) (string, *string) {
		result = start(r.chatFrameContext(ctx), subject)
		return result.Outcome.String(), &result.Reason
	})
	if err != nil {
		return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeUnavailable, Reason: "admission:unavailable"}, nil
	}
	return result, nil
}

func (r *chatV3Receiver) Observe(request string, cursor, maxEvents, maxBytes, waitMs int64) (wire.ChatPage, error) {
	return r.host.provider.ObserveV3(r.chatFrameContext(r.call.WaitContext()), r.caller(), request, cursor, maxEvents, maxBytes, waitMs), nil
}

func (r *chatV3Receiver) Cancel(request string) (wire.ChatCancellation, error) {
	return r.host.provider.CancelV3(r.chatFrameContext(r.ctx), r.caller(), request), nil
}

type remoteChatV3 struct{ *remoteChat }

func (r *remoteChatV3) GetHistoryWindow() (wire.ChatHistoryRead, error) {
	return r.provider.GetChatHistoryWindow(r.subject), nil
}
func (r *remoteChatV3) Start(request wire.RequestV3) (wire.ChatAdmission, error) {
	return r.provider.StartV3(r.ctx, r.subject, request), nil
}
func (r *remoteChatV3) Observe(request string, cursor, maxEvents, maxBytes, waitMs int64) (wire.ChatPage, error) {
	return r.provider.ObserveV3(r.ctx, r.subject, request, cursor, maxEvents, maxBytes, waitMs), nil
}
func (r *remoteChatV3) Cancel(request string) (wire.ChatCancellation, error) {
	return r.provider.CancelV3(r.ctx, r.subject, request), nil
}

// remoteChatV4 serves chat@4 to a paired runtime on chat@3's operations.
type remoteChatV4 struct{ *remoteChatV3 }

func (r *remoteChatV4) Start(request wire.RequestV4) (wire.ChatAdmission, error) {
	return r.provider.StartV4(r.ctx, r.subject, request), nil
}

// DescribeMetadata states the provider's model capabilities for Describe; it
// grants nothing and changes no admission.
func (r *chatV3Receiver) DescribeMetadata() ([]string, map[string]string) {
	if r.host == nil || r.host.ModelCapabilities == nil {
		return r.receiver.DescribeMetadata()
	}
	names, caps := r.host.ModelCapabilities()
	return nil, router.CapabilityFacts(names, caps, r.engines()...)
}
