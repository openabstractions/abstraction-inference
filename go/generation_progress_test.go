package inference

import (
	"testing"

	routerwire "github.com/openabstractions/abstraction-router/go/abstraction/router"
)

func TestGenerationPrefillRequiresCurrentMonotonicEvidence(t *testing.T) {
	var progress generationProgress
	if progress.prefill(1, 10) {
		t.Fatal("prefill arrived before dispatch")
	}
	progress.started = true
	if !progress.prefill(1, 10) || progress.prefill(1, 10) || progress.prefill(2, 20) ||
		progress.prefill(11, 10) || !progress.prefill(2, 10) {
		t.Fatal("prefill must advance the same request's valid total")
	}
	progress.output = true
	if progress.prefill(3, 10) {
		t.Fatal("prefill arrived after output")
	}
}

func TestEveryDeclaredWireHasAnAdapterEntry(t *testing.T) {
	for _, kind := range routerwire.WireKinds {
		if _, ok := wireAdapters[kind]; !ok {
			t.Fatalf("wire %q has no adapter declaration", kind)
		}
	}
}
