package inference

import (
	"strings"
	"testing"

	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	"github.com/openabstractions/abstraction-inference/go/chatversion"
	router "github.com/openabstractions/abstraction-router/go"
)

// TestChat4CarriesItsWordsAndChat3KeepsItsShape starts one provider through
// both versions' generated clients. chat@4 takes the level max and reports
// it as level with no chat@3 effort; chat@3 refuses a text by digest as
// part:text, as published, and sends nothing upstream.
func TestChat4CarriesItsWordsAndChat3KeepsItsShape(t *testing.T) {
	store := &expiringTextStore{}
	f := setup(t, router.WireOpenAICompatible, func(c *Config) { c.StoredText = store.open })
	v4 := chat4Client(t, f.provider, caller)
	request := chat4HostedRequest(t, v4)
	request.Content.Options = &wire.ChatOptionsV4{Reasoning: &wire.ChatReasoningV4{Level: wire.ChatReasoningLevelMax}}
	start, err := v4.Start(request)
	if err != nil || start.Outcome != wire.ChatStartOutcomeAccepted {
		t.Fatalf("chat@4 start: %+v %v", start, err)
	}
	var end *wire.ChatResult
	for cursor, steps := int64(0), 0; end == nil && steps < 200; steps++ {
		page, err := v4.Observe(start.Request, cursor, 256, 65536, 1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range page.Events {
			if event.End != nil {
				end = event.End
			}
		}
		cursor = page.Next
	}
	if end == nil || end.ReasoningApplied == nil || end.ReasoningApplied.Level == nil || *end.ReasoningApplied.Level != wire.ChatReasoningLevelMax || end.ReasoningApplied.Effort != nil {
		t.Fatalf("chat@4 result: %+v", end)
	}

	v3 := wire.NewChatV3Client(&wire.ChatV3Dispatcher{Handler: chat3BoundFixture{f.provider, caller, t.Context()}})
	older := chat3HostedRequest(t, v3)
	older.Identity.Key = "by-digest"
	older.Content.Messages[0].Parts = []wire.ChatInputPart{{Kind: wire.PartKindText, Digest: store.put(make([]byte, 2<<20))}}
	posts := len(f.up.posts())
	start, err = v3.Start(older)
	if err != nil || start.Outcome != wire.ChatStartOutcomeInvalid || start.Reason != "part:text" || len(f.up.posts()) != posts {
		t.Fatalf("chat@3 with a text by digest: %+v %v", start, err)
	}
}

// endpointOf serves services as one endpoint does: a version it lacks
// answers as an older peer would.
type endpointOf []wire.ServedService

func (e endpointOf) ExchangeFrame(frame []byte) ([]byte, error) {
	return wire.ServeEndpoint(frame, "peer", "", e...)
}

type startRecorder struct {
	chat3BoundFixture
	v3 []wire.RequestV3
	v4 []wire.RequestV4
}

func (r *startRecorder) Start(request wire.RequestV3) (wire.ChatAdmission, error) {
	r.v3 = append(r.v3, request)
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: "op"}, nil
}

type startRecorderV4 struct{ *startRecorder }

func (r startRecorderV4) Start(request wire.RequestV4) (wire.ChatAdmission, error) {
	r.v4 = append(r.v4, request)
	return wire.ChatAdmission{Outcome: wire.ChatStartOutcomeAccepted, Request: "op"}, nil
}

// TestRelayStartsOnChat4AndFallsBackToChat3 relays to a peer with chat@4,
// which receives the level unchanged, and to a peer with chat@3 only, which
// receives max as high. A request with stored lists reads as the context
// overflow on the older peer, which never sees it.
func TestRelayStartsOnChat4AndFallsBackToChat3(t *testing.T) {
	asked := chatversion.Up(chat3RequestFixture())
	asked.Content.Options = &wire.ChatOptionsV4{Reasoning: &wire.ChatReasoningV4{Level: wire.ChatReasoningLevelMax}}

	newer := &startRecorder{}
	peer := endpointOf{&wire.ChatV3Dispatcher{Handler: newer}, &wire.ChatV4Dispatcher{Handler: startRecorderV4{newer}}}
	client := relayClient{ChatV3Client: wire.NewChatV3Client(peer), v4: wire.NewChatV4Client(peer), versions: &relayVersions{}}
	if a, err := client.Start(asked); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted || len(newer.v4) != 1 || len(newer.v3) != 0 ||
		newer.v4[0].Content.Options.Reasoning.Level != wire.ChatReasoningLevelMax {
		t.Fatalf("chat@4 peer: %+v %v, %d and %d starts", a, err, len(newer.v4), len(newer.v3))
	}

	older := &startRecorder{}
	peer = endpointOf{&wire.ChatV3Dispatcher{Handler: older}}
	client = relayClient{ChatV3Client: wire.NewChatV3Client(peer), v4: wire.NewChatV4Client(peer), versions: &relayVersions{}}
	if a, err := client.Start(asked); err != nil || a.Outcome != wire.ChatStartOutcomeAccepted || len(older.v3) != 1 ||
		older.v3[0].Content.Options.Reasoning.Effort != wire.ChatReasoningEffortHigh {
		t.Fatalf("chat@3 peer: %+v %v, %d starts", a, err, len(older.v3))
	}
	stored := asked
	stored.Content.MessageLists = []string{"sha256:" + strings.Repeat("ab", 32)}
	client = relayClient{ChatV3Client: wire.NewChatV3Client(peer), v4: wire.NewChatV4Client(peer), versions: &relayVersions{}}
	if a, err := client.Start(stored); err != nil || a.Outcome != wire.ChatStartOutcomeInvalid || a.Reason != overflowReasonPrefix+"0:0" || len(older.v3) != 1 {
		t.Fatalf("stored lists to a chat@3 peer: %+v %v, %d starts", a, err, len(older.v3))
	}
}
