package service

import (
	"context"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	inference "github.com/openabstractions/abstraction-inference/go"
	"github.com/openabstractions/abstraction-inference/go/abstraction/inference/models"
	router "github.com/openabstractions/abstraction-router/go"
)

type oneModel struct{}

func (oneModel) List(string, int64) (models.ModelList, error) {
	return models.ModelList{Outcome: models.ModelListOutcomeListed, Models: []models.ServedModel{{Modality: router.ProfileImage, Model: "sd15"}}, Version: "v1"}, nil
}

func (oneModel) Observe(version string, _ int64) (models.ModelListObservation, error) {
	return models.ModelListObservation{Outcome: models.ModelListObservationOutcomeUnchanged, Version: version}, nil
}

// A designated leaf lists its models to its designated runtime and answers
// forbidden, with the refusal record, to a caller it does not designate.
func TestModelListAnswersOnlyTheDesignatedRuntime(t *testing.T) {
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
	other := filepath.Join(filepath.Dir(program), "other-runtime.exe")
	for _, tc := range []struct {
		designated string
		want       models.ModelListOutcome
	}{{program, models.ModelListOutcomeListed}, {other, models.ModelListOutcomeForbidden}} {
		provider, err := inference.New(inference.Config{Router: router.New(),
			Decide: func(context.Context, inference.Subject, string, string) (string, error) { return "permitted", nil },
			Apply: func(context.Context, inference.Subject, string, string, string) (map[string]string, string) {
				return nil, "applied"
			}})
		if err != nil {
			t.Fatal(err)
		}
		endpoint := endpointFor(t)
		leaf, err := listenDesignatedAt(endpoint, provider, inference.ExecutionLocal, tc.designated)
		if err != nil {
			t.Fatal(err)
		}
		leaf.Models = func(context.Context) models.Models { return oneModel{} }
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- leaf.Serve(ctx) }()
		client := listen.FrameClient{Endpoint: endpoint, Server: &listen.ServerExpectation{Principal: principal, Program: program}, MaxFrame: 1 << 20}
		list, err := models.NewModelsClient(client.WithContext(t.Context())).List("", 16)
		stop()
		<-done
		provider.Close()
		if err != nil {
			t.Fatal(err)
		}
		if list.Outcome != tc.want {
			t.Fatalf("designated %s: List = %+v", tc.designated, list)
		}
		if tc.want == models.ModelListOutcomeForbidden && (list.Refusal == nil || len(list.Models) != 0) {
			t.Fatalf("a forbidden list carries models or no refusal: %+v", list)
		}
	}
}
