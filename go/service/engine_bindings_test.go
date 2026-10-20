package service

import (
	"context"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	facade "github.com/openabstractions/abstraction-facade/go-core/go/abstraction/facade"
	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	router "github.com/openabstractions/abstraction-router/go"
)

// Architect ruling 2026-11-28 B, amendment: a designated leaf's Describe
// states each engine's binding and reason on every service it serves,
// ahead of its residency, within the 32 entries of each service's map.
func TestDescribeStatesEachEngineBinding(t *testing.T) {
	if programProofUnavailable() {
		t.Skip("Program proof unavailable")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	program := identity.CanonicalProgramPath(filepath.Clean(exe))
	current, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	principal := identity.User{Kind: "posix", UID: os.Getuid()}
	if runtime.GOOS == "windows" {
		principal = identity.User{Kind: "windows", SID: current.Uid}
	}
	provider, err := inference.New(inference.Config{Router: router.New(),
		Decide: func(context.Context, inference.Subject, string, string) (string, error) { return "permitted", nil },
		Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
			return nil, "applied"
		}})
	if err != nil {
		t.Fatal(err)
	}
	endpoint := endpointFor(t)
	leaf, err := listenDesignatedAt(endpoint, provider, inference.ExecutionLocal, program)
	if err != nil {
		t.Fatal(err)
	}
	engines := []router.Engine{
		{ID: "llamacpp", Binding: "http-path", BindingReason: "the publisher's llama-server binds its own socket path; E2's OA IPC package replaces it"},
		{ID: "sdcpp", Binding: "loopback", BindingReason: "the publisher's sd-server listens on TCP alone; OA's build is not installed here"},
	}
	leaf.EngineBindings = func() []router.Engine { return engines }
	var many []string
	for i := range 40 {
		many = append(many, fmt.Sprintf("model-%d", i))
	}
	leaf.Residents = func() []string { return many }
	contexts := map[string]int64{}
	for _, name := range many {
		contexts[name] = 8192
	}
	leaf.ResidentContexts = func() map[string]int64 { return contexts }
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- leaf.Serve(ctx) }()
	defer func() { stop(); <-done; provider.Close() }()

	client := listen.FrameClient{Endpoint: endpoint, Server: &listen.ServerExpectation{Principal: principal, Program: program},
		Timeout: 5 * time.Second, MaxFrame: 1 << 20}
	description, err := facade.NewEndpointClient(client).Describe()
	if err != nil {
		t.Fatal(err)
	}
	if len(description.Services) == 0 {
		t.Fatal("the leaf described no service")
	}
	for _, service := range description.Services {
		got := router.ParseEngineBindingCapabilities(service.Capabilities)
		if len(got) != 2 || got[0] != engines[0] || got[1] != engines[1] {
			t.Fatalf("%s states engines %+v", service.Contract, got)
		}
		if len(service.Capabilities) > 32 {
			t.Fatalf("%s states %d capability entries", service.Contract, len(service.Capabilities))
		}
		if service.Contract == "abstraction.inference/chat@1" {
			names, ok := router.ParseResidentCapabilities(service.Capabilities)
			if !ok || len(names) == 0 || names[0] != "model-0" {
				t.Fatalf("chat@1 residency beside the engine facts: %v %v", names, ok)
			}
		}
	}
}
