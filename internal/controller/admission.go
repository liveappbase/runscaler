package controller

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"

	"github.com/actions/scaleset"
)

// ErrDraining is what AdmissionClient returns for a request it refuses:
// the drain closed admission to AcquireJobs before the request was sent.
var ErrDraining = errors.New("this runner is draining: the acquisition request was not sent")

type admissionKey struct{}

// admission is one AcquireJobs call's gate: closed reports the drain, and
// sent records that a request passed it.
type admission struct {
	closed func() bool
	sent   atomic.Bool
}

// WithAdmission marks ctx as an AcquireJobs call's: each HTTP request on it
// that AdmissionClient sends, the first and every SDK retry, is refused
// once closed reports true, and the refusal ends the call at once.
func WithAdmission(ctx context.Context, closed func() bool) context.Context {
	ctx, _ = withAdmission(ctx, closed)
	return ctx
}

func withAdmission(ctx context.Context, closed func() bool) (context.Context, *admission) {
	a := &admission{closed: closed}
	ctx = context.WithValue(ctx, admissionKey{}, a)
	return scaleset.WithRequestRetry(ctx, func(cfg *scaleset.RetryConfig) {
		next := cfg.ShouldRetry
		if next == nil {
			next = scaleset.DefaultShouldRetry
		}
		cfg.ShouldRetry = func(ctx context.Context, resp *http.Response, err error) (bool, error) {
			if errors.Is(err, ErrDraining) {
				return false, err
			}
			return next(ctx, resp, err)
		}
	}), a
}

// AdmissionClient wraps a message session's HTTP client: a request on a
// context WithAdmission marked is sent only while its gate is open, checked
// just before the request goes to inner. The drain sets its flag before it
// cancels anything, so from the drain's start no acquisition request is
// sent, whatever goroutine cancels the call's context and when.
func AdmissionClient(inner scaleset.HTTPClient) scaleset.HTTPClient { return admissionClient{inner} }

type admissionClient struct{ inner scaleset.HTTPClient }

func (c admissionClient) Do(req *http.Request) (*http.Response, error) {
	if a, ok := req.Context().Value(admissionKey{}).(*admission); ok {
		if a.closed() {
			return nil, ErrDraining
		}
		a.sent.Store(true)
	}
	return c.inner.Do(req)
}
