package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/health"
	"github.com/ysya/runscaler/internal/slots"
)

// dvtCheckSocket is the root `dvt-reaper --check` socket (runner repo).
const dvtCheckSocket = "/run/dvt-check.sock"

type slotPoolDeps struct {
	fs      slots.FS
	checker slots.Checker
	logger  *slog.Logger
	// listen makes the socket; nil = slots.Listen.
	listen func(path string) (slots.Acceptor, error)
}

func defaultSlotPoolDeps(logger *slog.Logger) slotPoolDeps {
	return slotPoolDeps{fs: slots.DefaultFS, checker: slots.SocketChecker{Path: dvtCheckSocket}, logger: logger}
}

// slotPool is the served [slots] pool.
type slotPool struct {
	pool     *slots.Pool
	stopOnce sync.Once
	stop     func()
	// failed gets the error that ended the socket's serving.
	failed chan error
}

// startSlotPool counts the grant markers, then serves the socket. Call it
// before the first GitHub call and the first CI Acquire.
func startSlotPool(ctx context.Context, sc config.SlotsConfig, broker *capacity.Broker, deps slotPoolDeps) (*slotPool, error) {
	broker.SetHold(sc.Hold(), sc.HoldMax())
	pool := slots.New(slots.Options{
		Broker: broker, FS: deps.fs, Checker: deps.checker, GrantedDir: sc.GrantedDir(),
		Off: sc.DVitestOff(), OffFile: sc.OffFile, LeaseMax: sc.LeaseMax(),
		SlotCPUs: sc.SlotCPUs, SlotMemoryMiB: sc.SlotMemoryMiB, Logger: deps.logger,
	})
	if err := pool.Recover(); err != nil {
		return nil, fmt.Errorf("slot pool: %w", err)
	}
	listen := deps.listen
	if listen == nil {
		listen = func(path string) (slots.Acceptor, error) { return slots.Listen(path) }
	}
	ln, err := listen(sc.Socket)
	if err != nil {
		return nil, fmt.Errorf("slot pool socket: %w", err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	failed := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		srv := &slots.Server{Pool: pool, Logger: deps.logger}
		if err := srv.Serve(ctx, ln); err != nil {
			deps.logger.Error("Slot pool socket stopped; the runner drains (running jobs finish) and then exits with this error", slog.Any("error", err))
			failed <- err
		}
	}()
	go func() { defer wg.Done(); pool.Run(ctx) }()
	h := pool.Health()
	deps.logger.Info("Slot pool serving", slog.String("socket", sc.Socket),
		slog.Int("dvitest_in_use", h.DVitestInUse), slog.Int("dvitest_unclaimed", h.DVitestUnclaimed), slog.Bool("dvitest_off", h.Off))
	return &slotPool{pool: pool, stop: func() { cancel(); wg.Wait() }, failed: failed}, nil
}

// drain answers every later claim busy draining. Granted scopes run on.
func (sp *slotPool) drain() {
	if sp != nil {
		sp.pool.SetDraining()
	}
}

// close stops serving; it waits for no dvitest run and keeps the markers.
func (sp *slotPool) close() {
	if sp != nil {
		sp.stopOnce.Do(sp.stop)
	}
}

// pollAdvertised is a set's poll value: its runners, read inside
// AdvertisedFrom, so a poll's release count never postdates them.
func pollAdvertised(c *capacity.Allocator, ownInUse func() int, maxRunners int) func() (int, uint64) {
	return func() (int, uint64) { return c.AdvertisedFrom(ownInUse, maxRunners) }
}

// wireBroker wakes each set's poll loop on a broker change and kicks the
// broker when a macOS permit returns.
func wireBroker(b *capacity.Broker, host permitSource, runtimes []*scaleSetRuntime) {
	for _, rt := range runtimes {
		rt.changes = make(chan struct{}, 1)
		b.OnChange(rt.notifyChange)
	}
	if host != nil {
		host.OnPermitChange(b.Kick)
	}
}

type permitSource interface{ OnPermitChange(func()) }

// poolHealth is /healthz's view of the broker and the served pool. The
// health server can ask while startup is still starting the pool.
type poolHealth struct {
	pool atomic.Pointer[slotPool]
}

func (ph *poolHealth) set(sp *slotPool) { ph.pool.Store(sp) }

func (ph *poolHealth) status(b *capacity.Broker) health.CapacityStatus {
	snap := b.Snapshot()
	status := health.CapacityStatus{Limit: snap.Limit, InUse: snap.InUse, Waiters: snap.Waiters, DVitestInUse: snap.DVitestInUse}
	if !snap.HoldUntil.IsZero() {
		status.DVitestHoldUntil = snap.HoldUntil.UTC().Format(time.RFC3339)
	}
	if sp := ph.pool.Load(); sp != nil {
		h := sp.pool.Health()
		status.DVitestOverTime, status.DVitestOverLimit, status.DVitestUnclaimed = h.DVitestOverTime, h.DVitestOverLimit, h.DVitestUnclaimed
		status.DVitestMarkerUnreadable, status.DVitestMarkerDirMissing = h.DVitestMarkerUnreadable, h.MarkerDirMissing
	}
	return status
}
