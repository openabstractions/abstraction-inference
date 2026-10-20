package inference

import (
	"context"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

type requestHoldKey struct{}

// WithRequestHold gives an admission the count of the large request it reads.
// keep hands that count over: an operation accepted under ctx calls it before
// Start returns, and runs release when it drops the request's content. A
// refused admission never calls it, and the caller ends the count itself.
func WithRequestHold(ctx context.Context, keep func() (release func())) context.Context {
	return context.WithValue(ctx, requestHoldKey{}, keep)
}

func keepRequest(ctx context.Context) func() {
	if keep, _ := ctx.Value(requestHoldKey{}).(func() func()); keep != nil {
		return keep()
	}
	return func() {}
}

// Requests is the table every endpoint and gateway window over this provider
// counts large requests in.
func (p *Provider) Requests() *listen.RequestTable { return p.requests }

// holdRequest adds release to what ends with the operation's request
// count, for memory the operation reads in after it was accepted or along
// with its request.
func (op *operation) holdRequest(release func()) {
	op.mu.Lock()
	defer op.mu.Unlock()
	before := op.releaseRequest
	op.releaseRequest = func() {
		if before != nil {
			before()
		}
		release()
	}
}

// dropRequest drops the content this operation was started with and ends its
// count. The guarantees stay: they describe the operation.
func (op *operation) dropRequest() {
	op.mu.Lock()
	var tools *chat3Run
	if op.chat3 != nil {
		op.chat3.request.Content = wire.ChatContentV4{Guarantees: op.chat3.request.Content.Guarantees}
		tools = op.chat3
	}
	release := op.releaseRequest
	op.releaseRequest = nil
	op.mu.Unlock()
	tools.releaseTools()
	if release != nil {
		release()
	}
}

// The weight of one byte that opens an object, and of one that opens an array
// or separates values, above the byte itself. A decoded part takes far more
// memory than its spelling.
const (
	objectWeight    = 512
	separatorWeight = 128
)

// RequestWeight is the memory a received frame is counted as
// (listen.FramedCall.Weigh): its bytes, and a share for each object, array and
// separator outside its strings. It reads each byte once, of any frame, and
// allocates nothing.
func RequestWeight(frame []byte) int64 {
	weight, text := int64(len(frame)), false
	for i := 0; i < len(frame); i++ {
		switch frame[i] {
		case '"':
			text = !text
		case '\\':
			if text {
				i++
			}
		case '{':
			if !text {
				weight += objectWeight
			}
		case '[', ',':
			if !text {
				weight += separatorWeight
			}
		}
	}
	return weight
}
