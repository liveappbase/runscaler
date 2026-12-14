package poll

import (
	"context"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync"

	"github.com/actions/scaleset"
)

type wireKey struct{}

type wireWatch struct {
	f     func(open bool)
	queue func() string
}

// withWire marks ctx as a poll's: its capacity-bearing message request (a
// GET to queue(), the session's message queue URL, carrying the capacity
// header), sent through WireClient, reports to f whether it is at GitHub.
func withWire(ctx context.Context, f func(open bool), queue func() string) context.Context {
	return context.WithValue(ctx, wireKey{}, wireWatch{f, queue})
}

// isPoll reports whether req is the message poll that carries the
// advertised capacity: GET, to the message queue, with the capacity header.
// The session refresh a 401 makes on the same context is not.
func (w wireWatch) isPoll(req *http.Request) bool {
	if req.Method != http.MethodGet || req.Header.Get(scaleset.HeaderScaleSetMaxCapacity) == "" {
		return false
	}
	queue, err := url.Parse(w.queue())
	return err == nil && req.URL.Scheme == queue.Scheme && req.URL.Host == queue.Host && req.URL.Path == queue.Path
}

// WireClient wraps a message session's HTTP client so that a poll's request
// tells the loop's Watch when it is at GitHub: from the moment it is written
// to the connection until Do returns (the answer's headers, an error, or a
// cancel). The SDK retries a failed poll above this client, so its retry
// delay is never "at GitHub". Any other request, a session refresh on the
// poll's context included, passes through.
func WireClient(inner scaleset.HTTPClient) scaleset.HTTPClient { return wireClient{inner} }

type wireClient struct{ inner scaleset.HTTPClient }

func (c wireClient) Do(req *http.Request) (*http.Response, error) {
	w, ok := req.Context().Value(wireKey{}).(wireWatch)
	if !ok || !w.isPoll(req) {
		return c.inner.Do(req)
	}
	f := w.f
	var mu sync.Mutex
	done := false
	trace := &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
		if info.Err != nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if !done { // the transport may report the write after Do returned
			f(true)
		}
	}}
	resp, err := c.inner.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	mu.Lock()
	done = true
	mu.Unlock()
	f(false)
	return resp, err
}
