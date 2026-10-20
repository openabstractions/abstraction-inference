package inference

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// titleForwardFixture is the chat request the runtime forwards to a native
// model host for a title: the shared fixture the model host's own test
// answers.
var titleForwardFixture = filepath.Join("testdata", "title-native-forward.v4")

// The runtime's relay writes a title request for a native model host as
// exactly the shared fixture: local-only and free-capacity, the model the
// route chose, and the identity the relay derives for its caller.
func TestTitleForwardToANativeHostIsTheSharedFixture(t *testing.T) {
	f := setup(t, router.WireOpenAICompatible, nil)
	op := chat3RelayOperation(t, f.provider)
	op.host = &router.Host{Name: "modelhost", Wire: router.WireNative}
	op.model = "tiny:1b"
	op.chat3.request.Content.Messages[0].Parts[0].Text = "title"
	op.chat3.request.Content.Guarantees = []wire.ChatGuarantee{wire.ChatGuaranteeLocalOnly, wire.ChatGuaranteeFreeCapacity}
	relay := &chat3RelayFixture{admission: wire.ChatAdmission{Outcome: wire.ChatStartOutcomeUnsupported}}
	f.provider.runChat3Relay(context.Background(), op, wire.Request{}, func(context.Context) chat3RelayClient { return relay })
	if len(relay.starts) != 1 {
		t.Fatalf("%d starts", len(relay.starts))
	}
	want, err := os.ReadFile(titleForwardFixture)
	if err != nil {
		t.Fatal(err)
	}
	fixture, err := wire.DecodeRequestV4(want)
	if err != nil {
		t.Fatalf("the fixture does not decode: %v", err)
	}
	// The relay keys each forward with a secret of its own runtime; the key's
	// form is the join, and the fixture carries one such key.
	forwarded := relay.starts[0]
	if !strings.HasPrefix(forwarded.Identity.Key, "sha256:") {
		t.Fatalf("relay key %q", forwarded.Identity.Key)
	}
	forwarded.Identity.Key = fixture.Identity.Key
	if got := wire.EncodeRequestV4(&forwarded); !bytes.Equal(got, want) {
		t.Fatalf("the relay wrote\n%s\nthe fixture holds\n%s", got, want)
	}
}
