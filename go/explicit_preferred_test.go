package inference_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	inference "github.com/openabstractions/abstraction-inference/go"
	wire "github.com/openabstractions/abstraction-inference/go/abstraction/inference/api"
	router "github.com/openabstractions/abstraction-router/go"
)

// An explicit request naming a family, served by a differently named file,
// journals the served model and the asked name as preferred_model.
func TestExplicitFamilyRequestJournalsAskedAndServed(t *testing.T) {
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(local.Close)
	journal, err := inference.OpenJournal(filepath.Join(t.TempDir(), "audit.jsonl"), 8, nil)
	if err != nil {
		t.Fatal(err)
	}
	appended := make(chan struct{}, 8)
	journal.OnAppend(func() { appended <- struct{}{} })
	routes := router.New(router.OpenAICompatible("local", local.URL, "/v1", []string{"qwen3:8b-q2_K"}))
	p, err := inference.New(inference.Config{Router: routes, SurveyAge: time.Hour, Record: func(r inference.Record) { _ = journal.Append(r) },
		LocalHTTP: func(context.Context, *router.Host) (*http.Client, error) { return local.Client(), nil },
		Decide:    func(context.Context, inference.Subject, string, string) (string, error) { return "permitted", nil },
		Apply:     func(context.Context, inference.Subject, string, string, string) (map[string]string, string) { return nil, "applied" },
	})
	if err != nil {
		t.Fatal(err)
	}
	req := inference.RequestFromContent("qwen3:8b", wire.RequestContent{Messages: []wire.Message{{Role: wire.RoleUser, Parts: []wire.Part{{Kind: wire.PartKindText, Text: "hi"}}}}})
	a := p.Start(t.Context(), inference.Subject{Account: "a", Program: "/apps/chat"}, req)
	if a.Outcome != wire.StartOutcomeAccepted || a.Model != "qwen3:8b-q2_K" {
		t.Fatalf("admission %+v", a)
	}
	for {
		page := journal.Requests(0, 16)
		for _, e := range page.Entries {
			if e.Entry.Operation == a.Operation && e.Entry.Outcome != "accepted" {
				if e.Entry.Model != "qwen3:8b-q2_K" || e.PreferredModel != "qwen3:8b" || e.Selection != "explicit_model" {
					t.Fatalf("journal entry %+v", e)
				}
				return
			}
		}
		select {
		case <-appended:
		case <-t.Context().Done():
			t.Fatal("no end record")
		}
	}
}
