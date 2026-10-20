package inference

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"
)

// singleSendClient owns a new HTTP/1.1 transport. Each request uses a new
// connection, so Go's reused-connection and HTTP/2 retries do not apply.
func singleSendClient() *http.Client {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		DisableKeepAlives:     true,
		Protocols:             protocols,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          map[string]func(string, *tls.Conn) http.RoundTripper{},
		TLSClientConfig:       &tls.Config{NextProtos: []string{"http/1.1"}},
	}
	return &http.Client{Transport: &singleSendTransport{inner: transport}}
}

// singleSendTransport only gives an admitted caller the RoundTripper it
// needs. The transport's connection and TLS settings stay inside inference.
type singleSendTransport struct{ inner *http.Transport }

func (t *singleSendTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.inner.RoundTrip(req)
}
