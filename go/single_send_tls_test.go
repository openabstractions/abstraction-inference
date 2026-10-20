package inference

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"sync/atomic"
	"testing"
)

func TestSingleSendTLSUsesHTTP11AndChecksCertificates(t *testing.T) {
	const child = "OA_TEST_SINGLE_SEND_TLS"
	switch mode := os.Getenv(child); mode {
	case "trusted", "untrusted":
		checkSingleSendTLS(t, mode == "trusted")
	default:
		for _, mode := range []string{"trusted", "untrusted"} {
			t.Run(mode, func(t *testing.T) {
				debug := os.Getenv("GODEBUG")
				if debug != "" {
					debug += ","
				}
				command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSingleSendTLSUsesHTTP11AndChecksCertificates$")
				command.Env = append(os.Environ(), child+"="+mode, "GODEBUG="+debug+"x509usefallbackroots=1")
				if output, err := command.CombinedOutput(); err != nil {
					t.Fatalf("isolated TLS fixture: %v\n%s", err, output)
				}
			})
		}
	}
}

func checkSingleSendTLS(t *testing.T, trusted bool) {
	t.Helper()
	var requests atomic.Int64
	service := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Proto != "HTTP/1.1" || !r.Close || r.TLS.NegotiatedProtocol != "http/1.1" || r.Header.Get("Authorization") != "Bearer fixture-key" {
			t.Error("ordinary TLS request did not reach the server with its expected protocol and header")
		}
		_, _ = io.WriteString(w, "fixture response")
	}))
	service.EnableHTTP2 = true
	service.TLS = &tls.Config{NextProtos: []string{"h2", "http/1.1"},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if !slices.Equal(hello.SupportedProtos, []string{"http/1.1"}) {
				t.Errorf("unexpected TLS protocol offer %q", hello.SupportedProtos)
			}
			return nil, nil
		},
	}
	service.StartTLS()
	t.Cleanup(service.Close)
	// This test process has a private root pool. It never writes to the
	// platform certificate store or changes the provider's TLS settings.
	roots := x509.NewCertPool()
	if trusted {
		roots.AddCert(service.Certificate())
	}
	x509.SetFallbackRoots(roots)
	client := singleSendClient()
	do := func(address string) (*http.Response, error) {
		t.Helper()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, address, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer fixture-key")
		return client.Do(request)
	}
	response, err := do(service.URL)
	if response != nil {
		defer response.Body.Close()
	}
	if !trusted {
		var authority x509.UnknownAuthorityError
		if !errors.As(err, &authority) || requests.Load() != 0 {
			t.Fatalf("unexpected result with an untrusted fixture certificate: %v, %d requests", err, requests.Load())
		}
		return
	}
	if err != nil || response == nil || response.StatusCode != http.StatusOK || requests.Load() != 1 {
		t.Fatalf("trusted fixture response: %v, %d requests", err, requests.Load())
	}
	if body, err := io.ReadAll(response.Body); err != nil || string(body) != "fixture response" {
		t.Fatalf("trusted fixture body %q: %v", body, err)
	}

	var strictRequests atomic.Int64
	strict := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		strictRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	strict.EnableHTTP2 = true
	strict.TLS = &tls.Config{NextProtos: []string{"h2"},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if !slices.Contains(hello.SupportedProtos, "h2") {
				return nil, errors.New("fixture requires HTTP/2")
			}
			return nil, nil
		},
	}
	strict.StartTLS()
	t.Cleanup(strict.Close)
	if result, err := do(strict.URL); err == nil || result != nil || strictRequests.Load() != 0 {
		if result != nil {
			result.Body.Close()
		}
		t.Fatalf("HTTP/2-only fixture received HTTP content: %v, %d requests", err, strictRequests.Load())
	}
}
