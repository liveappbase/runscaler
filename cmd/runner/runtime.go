package main

import (
	"context"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	dockerclient "github.com/moby/moby/client"

	"github.com/ysya/runscaler/internal/actionscache"
	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/diagnostics"
	"github.com/ysya/runscaler/internal/diskguard"
	"github.com/ysya/runscaler/internal/health"
	"github.com/ysya/runscaler/internal/provider"
	"github.com/ysya/runscaler/internal/versioncheck"
)

// runtimeBackends is what startup connected for the configured providers.
type runtimeBackends struct {
	dockerClients map[string]*dockerclient.Client // keyed by Docker socket
	dockerPulls   *provider.DockerImagePullCoordinator
	tartHost      *provider.TartHostCoordinator // nil without Tart scale sets
}

// scaleSetRuntime is one scale set as the manager runs it: its resolved
// config plus what startup connected or detected for it.
type scaleSetRuntime struct {
	maxRunners int
	index      int
	config     config.ScaleSetConfig
	logger     *slog.Logger        // set by runManager before the controller starts
	capacity   *capacity.Allocator // set by runManager when the broker exists
	changes    chan struct{}       // wakes the poll loop to re-read advertised

	// Exactly one is set.
	docker *dockerRuntime
	tart   *tartRuntime
}

type dockerRuntime struct {
	client *dockerclient.Client
	pulls  *provider.DockerImagePullCoordinator
}

type tartRuntime struct {
	host       *provider.TartHostCoordinator
	guest      provider.TartGuest
	guestKnown bool

	// linux is what the broker reads, from any goroutine: set once the
	// guest is detected as Linux.
	linux atomic.Bool
	// permitFree overrides the host's permit read (tests).
	permitFree func() bool
}

// newScaleSetRuntimes returns one runtime per scale set, in input order, with
// index set to its position. A Tart scale set carries only the shared Tart
// host; every other scale set carries the Docker client for its socket and
// the shared image pull coordinator. logger and capacity are left unset.
// b.dockerClients must hold a client for every non-Tart scale set's socket; a
// missing one becomes a nil client.
func newScaleSetRuntimes(scaleSets []config.ScaleSetConfig, b runtimeBackends) []*scaleSetRuntime {
	runtimes := make([]*scaleSetRuntime, len(scaleSets))
	for i, ss := range scaleSets {
		rt := &scaleSetRuntime{index: i, config: ss, maxRunners: ss.MaxRunners}
		if ss.IsTart() {
			rt.tart = &tartRuntime{host: b.tartHost}
		} else {
			rt.docker = &dockerRuntime{client: b.dockerClients[ss.Docker.Socket], pulls: b.dockerPulls}
		}
		runtimes[i] = rt
	}
	return runtimes
}

// managerDeps are the process-wide dependencies every controller shares.
type managerDeps struct {
	drain        <-chan struct{}
	drainTimeout time.Duration
	health       *health.HealthServer
	guard        *diskguard.Guard
	diagnostics  *diagnostics.Store
	captureLogs  bool
	nativeCache  *actionscache.Service
	console      *os.File
	logFile      *config.LogFileWriter

	// retrySetup: the slot pool serves, so a set's failed registration is
	// retried (from setupRetry) instead of ending the process.
	retrySetup bool
	setupRetry time.Duration

	// newClient and versionCheck are the GitHub-facing seams; nil = real.
	newClient    func(*scaleSetRuntime) (setClient, error)
	versionCheck func(context.Context, *slog.Logger)
	// newProvider replaces the set's instance provider (tests); nil = real.
	newProvider func(*scaleSetRuntime) provider.InstanceProvider
}

func (d managerDeps) client(rt *scaleSetRuntime) (setClient, error) {
	if d.newClient != nil {
		return d.newClient(rt)
	}
	return newSetClient(rt)
}

func (d managerDeps) checkVersion(ctx context.Context, logger *slog.Logger) {
	if d.versionCheck != nil {
		d.versionCheck(ctx, logger)
		return
	}
	release, err := versioncheck.Latest(ctx)
	if err != nil {
		return
	}
	if versioncheck.IsNewer(version, release.TagName) {
		logAvailableUpdate(logger, version, release.TagName)
	}
}

// newProvider builds this scale set's instance provider from the part
// newScaleSetRuntimes gave it. It is the one place a provider is constructed.
// For Tart it also starts the warm pool, so call it once, when the controller
// is about to run.
func (rt *scaleSetRuntime) newProvider(ctx context.Context, deps managerDeps) provider.InstanceProvider {
	if deps.newProvider != nil {
		return deps.newProvider(rt)
	}
	if rt.tart != nil {
		tb := provider.NewTartProviderWithCoordinator(rt.config, rt.logger, rt.tart.host, rt.tart.guest)
		tb.StartPool(ctx) // starts warm pool if tart-pool-size > 0 (Linux guests only)
		return tb
	}
	dp := provider.NewDockerProviderWithCoordinator(rt.config, rt.docker.client, rt.logger, rt.docker.pulls)
	dp.EnableDiagnosticLogs(deps.captureLogs && deps.diagnostics != nil)
	return dp
}

// macOSPermitFree is the read the slot pool uses for "a macOS set can use a
// slot now"; nil for a set that never runs a macOS guest. It is read late:
// the broker exists before the Tart guests are detected, and a guest still
// unknown counts as macOS.
func (rt *scaleSetRuntime) macOSPermitFree() func() bool {
	if rt.tart == nil || rt.tart.host == nil || (rt.tart.guestKnown && rt.tart.guest == provider.TartGuestLinux) {
		return nil
	}
	t := rt.tart
	free := t.host.MacOSPermitFree
	if t.permitFree != nil {
		free = t.permitFree
	}
	return func() bool { return t.linux.Load() || free() }
}

// capacityOptions are the set's class and, for macOS, its permit read.
func (rt *scaleSetRuntime) capacityOptions() []capacity.GroupOption {
	var opts []capacity.GroupOption
	if rt.config.Priority == "high" {
		opts = append(opts, capacity.WithClass(capacity.ClassHigh))
	}
	if canUse := rt.macOSPermitFree(); canUse != nil {
		opts = append(opts, capacity.WithCanUse(canUse))
	}
	return opts
}

// notifyChange wakes this set's poll loop; it never blocks.
func (rt *scaleSetRuntime) notifyChange() {
	if rt.changes == nil {
		return
	}
	select {
	case rt.changes <- struct{}{}:
	default:
	}
}
