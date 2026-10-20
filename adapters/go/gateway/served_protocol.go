package gateway

import (
	"net/http"
	"strings"
)

// A servedProtocol is a model-server API the window speaks under its own path
// prefix, beside the /v1 routes. Its routes, error shape and liveness answer
// live in its own files; the window reaches it through this interface.
type servedProtocol interface {
	// prefix is the path prefix of the protocol's routes.
	prefix() string
	// writeError answers in the protocol's error shape.
	writeError(rw http.ResponseWriter, status int, message string)
	// writeRefusal answers a refusal in the protocol's error shape.
	writeRefusal(rw http.ResponseWriter, f refusal)
	// liveness answers HEAD / and GET /.
	liveness(rw http.ResponseWriter)
	// onlyRefusal answers a path outside the prefix on a window limited to
	// this protocol.
	onlyRefusal(rw http.ResponseWriter)
	// catalogPath reports a model management route the window refuses.
	catalogPath(path string) bool
	// route is the handler of a method and path, or nil.
	route(w *Window, method, path string) func(http.ResponseWriter, *http.Request, Bound, Grant)
	// routeList names the protocol's routes for the window's not-found answer.
	routeList() string
}

// protocol is the window's served protocol; a window built without New
// speaks the one every window speaks.
func (w *Window) protocol() servedProtocol {
	if w.served == nil {
		return windowProtocol
	}
	return w.served
}

// owns reports a request on one of the protocol's routes.
func (w *Window) owns(r *http.Request) bool {
	return strings.HasPrefix(r.URL.Path, w.protocol().prefix())
}
