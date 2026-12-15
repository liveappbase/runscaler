package main

import (
	"context"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/controller"
	"github.com/ysya/runscaler/internal/poll"
	"github.com/ysya/runscaler/internal/regsweep"
)

// setClient is what one scale set's run asks of GitHub. realSetClient
// serves it from *scaleset.Client; tests fake it.
type setClient interface {
	scaleSetAPI
	controller.ScaleSetClient
	regsweep.ScaleSetAPI
	SetSystemInfo(scaleset.SystemInfo)
	openSession(ctx context.Context, scaleSetID int, owner string) (sessionClient, error)
}

// sessionClient is one message session: polled, acquiring, closed.
type sessionClient interface {
	poll.Client
	controller.JobAcquirer
	Close(ctx context.Context) error
}

type realSetClient struct{ *scaleset.Client }

// openSession gives the session the SDK's default HTTP client (the one
// NewScalesetClient leaves in place) behind poll.WireClient, so the slot
// pool's hold hears when a poll's request is at GitHub, and behind
// controller.AdmissionClient, so no acquisition request goes out once the
// drain has started.
func (c realSetClient) openSession(ctx context.Context, scaleSetID int, owner string) (sessionClient, error) {
	wire := controller.AdmissionClient(poll.WireClient(scaleset.NewHTTPClient(scaleset.HTTPClientConfig{})))
	return c.MessageSessionClient(ctx, scaleSetID, owner, scaleset.WithHTTPClient(wire))
}

// newSetClient builds the real client for a scale set's run.
func newSetClient(rt *scaleSetRuntime) (setClient, error) {
	c, err := rt.config.NewScalesetClient(rt.logger)
	if err != nil {
		return nil, err
	}
	return realSetClient{c}, nil
}
