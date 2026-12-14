package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ysya/runscaler/internal/backoff"
	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/health"
)

// startSequence is runManager's start once the local checks are done. Its
// order is the contract the slot pool needs: see start.
type startSequence struct {
	cfg      config.Config
	runtimes []*scaleSetRuntime
	permits  permitSource
	slots    slotPoolDeps
	drain    *drainSignal
	logger   *slog.Logger

	// prepare pulls the images and reads the Tart guests.
	prepare func(context.Context) error
	// health starts the health server (nil server: none configured).
	health func(*capacity.Broker, *poolHealth) (*health.HealthServer, func(), error)
	// services starts the local services (native cache, health, disk guard)
	// and returns what the sets run with, and its cleanup.
	services func(*capacity.Broker, *poolHealth) (managerDeps, func(), error)
	// deps overrides parts of what services returns (tests).
	deps func(managerDeps) managerDeps
	// setupRetry is the first wait of the setup retries (default 5 s).
	setupRetry time.Duration
}

// start serves the slot pool first, with the grant markers counted, and
// only then pulls any image or makes any GitHub call. While the pool
// serves, a failed setup step (an image pull, a set's registration) is
// retried with backoff instead of ending the process, so `state` and
// `busy starting` stay answered; a drain or ctx ends the retries. With no
// pool, a failed step stops the start as before.
//
// A slot pool socket that stops serving drains the runner as the first
// SIGTERM does (busy runners finish, the listeners deliver their
// completions, no new start, no dvitest grant), and start then returns its
// error.
func (q startSequence) start(ctx context.Context) error {
	if q.drain == nil {
		q.drain = newDrainSignal()
	}
	var mu sync.Mutex
	var stopped error
	err := q.run(ctx, func(cause error) {
		mu.Lock()
		if stopped == nil {
			stopped = cause
		}
		mu.Unlock()
		q.drain.request()
	})
	mu.Lock()
	defer mu.Unlock()
	return errors.Join(stopped, err)
}

// errSlotPoolStopped marks the cause of a stop by the slot pool socket.
var errSlotPoolStopped = errors.New("slot pool socket stopped")

// drainSignal is the process-wide drain: closed once, by the first SIGTERM
// or by a dead slot pool socket. A nil signal never drains.
type drainSignal struct {
	ch   chan struct{}
	once sync.Once
}

func newDrainSignal() *drainSignal { return &drainSignal{ch: make(chan struct{})} }

func (d *drainSignal) request() {
	if d != nil {
		d.once.Do(func() { close(d.ch) })
	}
}

func (d *drainSignal) done() <-chan struct{} {
	if d == nil {
		return nil
	}
	return d.ch
}

func (q startSequence) run(ctx context.Context, stop func(error)) error {
	broker := capacity.NewBroker(effectiveConcurrent(q.cfg, q.runtimes))
	registerCapacity(broker, q.runtimes)
	wireBroker(broker, q.permits, q.runtimes)
	var status poolHealth
	retry := q.cfg.Slots.Enabled()
	if retry {
		p, err := startSlotPool(ctx, q.cfg.Slots, broker, q.slots)
		if err != nil {
			return err
		}
		defer p.close()
		status.set(p)
		go func() {
			select {
			case <-q.drain.done():
				p.drain()
			case <-ctx.Done():
			}
		}()
		go func() {
			select {
			case err := <-p.failed:
				stop(fmt.Errorf("%w: %w", errSlotPoolStopped, err))
			case <-ctx.Done():
			}
		}()
	}
	var hs *health.HealthServer
	if q.health != nil {
		h, cleanup, err := q.health(broker, &status)
		if err != nil {
			cleanup()
			return err
		}
		defer cleanup()
		hs = h
	}
	if stopped, err := retrySetup(ctx, q.drain.done(), retry, q.setupRetry, q.logger, prepareStep, reportSetup(hs, prepareStep, q.prepare)); stopped || err != nil {
		return err
	}
	// The Tart guest limits may have lowered max-runners.
	broker.SetLimit(effectiveConcurrent(q.cfg, q.runtimes))
	deps, cleanup, err := q.services(broker, &status)
	if err != nil {
		cleanup()
		return err
	}
	defer cleanup()
	if q.deps != nil {
		deps = q.deps(deps)
	}
	deps.retrySetup, deps.setupRetry, deps.drain = retry, q.setupRetry, q.drain.done()
	return runScaleSets(ctx, q.cfg, q.runtimes, deps, q.logger)
}

const prepareStep = "prepare the runner images"

// setupError names the scale set whose setup step failed.
type setupError struct {
	set string
	err error
}

func (e *setupError) Error() string { return e.err.Error() }
func (e *setupError) Unwrap() error { return e.err }

// reportSetup wraps a setup step so that, while it fails, /readyz is 503
// and /healthz names the set (from a setupError, else "all sets"), the step
// and the last error; a success clears it. With no health server it is f.
func reportSetup(hs *health.HealthServer, step string, f func(context.Context) error) func(context.Context) error {
	if hs == nil {
		return f
	}
	marked := ""
	return func(ctx context.Context) error {
		err := f(ctx)
		if marked != "" {
			hs.ClearSetupFailing(marked)
			marked = ""
		}
		if err != nil {
			marked = "all sets"
			var se *setupError
			if errors.As(err, &se) {
				marked = se.set
			}
			hs.MarkSetupFailing(marked, step, err.Error())
		}
		return err
	}
}

// retrySetup runs f once, or, when retry is set, until it succeeds, with
// backoff from first (default 5 s) to a minute. A drain cancels f's ctx and
// ends the step: stopped reports a drain (in f or after it) or a cancelled
// ctx during the retries; err is then nil.
func retrySetup(ctx context.Context, drain <-chan struct{}, retry bool, first time.Duration, logger *slog.Logger, what string, f func(context.Context) error) (stopped bool, err error) {
	if first <= 0 {
		first = 5 * time.Second
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-drain:
			cancel()
		case <-ctx.Done():
		}
	}()
	for failures := 1; ; failures++ {
		err := f(ctx)
		if drained(drain) {
			logger.Info("Drain during setup; later setup steps are skipped", slog.String("step", what))
			return true, nil
		}
		if err == nil || !retry {
			return false, err
		}
		delay := backoff.Exponential(failures, first, time.Minute)
		logger.Error("Setup failed; the slot pool keeps serving and the step is retried",
			slog.String("step", what), slog.Duration("retryIn", delay), slog.Any("error", err))
		select {
		case <-ctx.Done():
			return true, nil
		case <-time.After(delay):
		}
	}
}

func drained(drain <-chan struct{}) bool {
	select {
	case <-drain:
		return true
	default:
		return false
	}
}
