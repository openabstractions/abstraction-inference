package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	inference "github.com/openabstractions/abstraction-inference/go"
)

type listBound struct{ Bound }

func (listBound) Subject() inference.Subject { return inference.Subject{Account: "a", Program: "p"} }

// A model list that is not ready answers 503 with its reason on every
// model route, never an empty list.
func TestModelListNotReadyIsAnErrorOnEveryRoute(t *testing.T) {
	notReady := func(context.Context, inference.Subject) ([]string, error) {
		return nil, errors.New("host recovery did not finish")
	}
	w := &Window{cfg: Config{Models: notReady}}
	for name, serve := range map[string]func(http.ResponseWriter, *http.Request, Bound, Grant){
		"/v1/models": w.models, "/api/tags": w.ollamaTags, "/api/ps": w.ollamaPS,
	} {
		rec := httptest.NewRecorder()
		serve(rec, httptest.NewRequest(http.MethodGet, name, nil), listBound{}, Grant{})
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "isn't ready yet") ||
			!strings.Contains(rec.Body.String(), "host recovery did not finish") {
			t.Fatalf("%s: %d %s", name, rec.Code, rec.Body)
		}
	}
}
