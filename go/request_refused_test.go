package inference

import (
	"errors"
	"testing"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
)

// An answer over the caller's maximum arrived after the Start ran, so it is no
// refusal for size: a client that sends the request again could pay twice.
func TestAnAnswerTooLargeIsNoRefusal(t *testing.T) {
	for _, c := range []struct {
		err     error
		refused bool
		reason  string
	}{
		{listen.ErrFrameTooLarge, false, "remote:uncertain"},
		{errors.Join(listen.ErrRequestUncertain, listen.ErrFrameTooLarge), false, "remote:uncertain"},
		{&wire.Refusal{Word: "encoded_size", Offset: 40}, false, "remote:uncertain"},
		{errors.Join(listen.ErrRequestNotSent, listen.ErrFrameTooLarge), true, "upstream:context_length_exceeded:0:0"},
		{errors.Join(listen.ErrRequestNotSent, listen.ErrRequestBusy), true, requestBusyReason},
		{&wire.Refusal{Word: "encoded_size"}, true, "upstream:context_length_exceeded:0:0"},
	} {
		reply, refused := requestRefused(c.err)
		reason := reply.Reason
		if !refused {
			reason = remoteRequestReason(c.err)
		}
		if refused != c.refused || reason != c.reason {
			t.Errorf("%v: refused %v %q", c.err, refused, reason)
		}
	}
}
