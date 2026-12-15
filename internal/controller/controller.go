package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/diagnostics"
	"github.com/ysya/runscaler/internal/metrics"
	"github.com/ysya/runscaler/internal/provider"
)

// ScaleSetClient abstracts the GitHub scale-set client methods used by the
// controller.
type ScaleSetClient interface {
	GenerateJitRunnerConfig(ctx context.Context, setting *scaleset.RunnerScaleSetJitRunnerSetting, scaleSetID int) (*scaleset.RunnerScaleSetJitRunnerConfig, error)
	RemoveRunner(ctx context.Context, runnerID int64) error
}

// DiskChecker is the pre-job-start disk-pressure check startInstanceWithLease
// consults
// before generating a JIT config for a new runner. internal/diskguard.Guard
// satisfies it: NeedsReclaim is a cheap per-filesystem statfs (no volume
// walking, no Measure), Sweep does the actual reclaim work when needed.
type DiskChecker interface {
	NeedsReclaim() (bool, error)
	Sweep(ctx context.Context) error
}

// ScaleSetController makes scaling decisions from the listener messages
// MessageHandler passes it and manages runner lifecycle via a pluggable
// InstanceProvider.
type ScaleSetController struct {
	instances      instanceState
	scaleSetID     int
	provider       provider.InstanceProvider
	scalesetClient ScaleSetClient
	minRunners     int
	maxRunners     int
	logger         *slog.Logger
	desiredMu      sync.Mutex
	desiredRunners int
	// demandDesired and demandCount are the desired count and runner count
	// demand was last computed from while the set could scale. acquired are
	// the jobs this set acquired whose statistics have not come yet;
	// superseded are those a newer message's statistics count, kept until
	// that message's desired count is applied, so the replacement is one
	// update. Each maps to its acquire time. acquiring are the jobs of an
	// AcquireJobs call in flight (GitHub may have assigned them already).
	// handled is the key (redeliveryKey) of the message whose starts and
	// completions were applied but which is not acked yet (its acquire or
	// its DELETE failed), so its redelivery, through a new session, only
	// acquires. All under desiredMu. demandMu orders each
	// compute-and-publish, so an older value is never published last.
	demandDesired int
	demandCount   int
	acquired      map[int64]time.Time
	superseded    map[int64]time.Time
	acquiring     []int64
	handled       string
	// handoff is open from SupersedeAcquired until its message is done
	// (EndHandoff): the superseded jobs' statistics are read, but the
	// desired count that counts them may not be applied yet. No publish
	// expires an acquired job while it is open; EndHandoff publishes the
	// deferred expiry.
	handoff  bool
	demandMu sync.Mutex
	// afterMarkDone runs inside HandleJobCompleted after the runner is
	// marked done (tests).
	afterMarkDone   func()
	desiredRevision uint64
	// pendingCompletions blocks scale-up between JobCompleted and the desired
	// count callback that follows it in the same listener message. Without the
	// barrier, fast cleanup could replace a runner using stale demand.
	pendingCompletions int
	// demandStale is set when a runner exits without a GitHub completion
	// message. Replacing it from the previous desired count can create a
	// permanent surplus runner if a delayed completion belongs to the dead
	// runner, so scaling resumes only after the listener refreshes demand.
	demandStale bool
	diskChecker DiskChecker
	capacity    *capacity.Allocator
	reconcile   chan struct{}
	// cancelAcquire abandons the reconciler's capacity wait when new work is
	// signalled (see acquireCapacity). Guarded by acquireMu.
	acquireMu          sync.Mutex
	cancelAcquire      context.CancelFunc
	workCtx            context.Context
	cancelWork         context.CancelFunc
	workerWG           sync.WaitGroup
	cleanupWG          sync.WaitGroup
	observerWG         sync.WaitGroup
	stopOnce           sync.Once
	draining           atomic.Bool
	runtimeMu          sync.Mutex
	runtime            metrics.RuntimeStatus
	diagnostics        *diagnostics.Store
	diagnosticScaleSet string
	diagnosticProvider string
	diagnosticSecrets  []string
	retryConfig        config.RetryConfig
	retryTimer         *time.Timer
	lastFailureAttempt uint64
	failureGeneration  uint64
	// startFailed notifies recovery after a JIT request or provider start
	// fails. Known registrations remain owned until direct cleanup finishes.
	startFailed          func()
	stateChange          func()
	registrationMu       sync.Mutex
	registrations        map[int]*pendingRegistration
	registrationInFlight bool
	// now is the clock of the acquired-job bound (tests).
	now func() time.Time
	// afterFunc arms the timer that expires acquired jobs at their age
	// limit (tests: a fake). expiryAt is when the armed one fires and
	// stopExpiry stops it; expiryOff (Shutdown) arms no more. Under
	// desiredMu.
	afterFunc  func(time.Duration, func()) func() bool
	expiryAt   time.Time
	stopExpiry func() bool
	expiryOff  bool
	// drainStarted ends when the drain (or Shutdown) starts: an AcquireJobs
	// call runs under it, so neither the call nor an SDK retry of it goes
	// on after that.
	drainStarted context.Context
	startDrain   context.CancelFunc
	// beforeDrainCancel runs before the drain's start cancels an RPC
	// context (tests).
	beforeDrainCancel func()
	// inHandoff runs once SupersedeAcquired has moved the acquired jobs
	// (tests).
	inHandoff func()
}

// Option configures optional ScaleSetController behavior at construction time.
type Option func(*ScaleSetController)

// WithDiskChecker wires a pre-job-start disk-pressure check into the
// ScaleSetController: startInstanceWithLease consults it before starting a
// new runner and reclaims first if free space is low. Omitting this option
// (the default) leaves diskChecker nil, so the check is skipped entirely.
// withClock sets the clock that ages acquisitions (tests).
func withClock(now func() time.Time) Option {
	return func(s *ScaleSetController) { s.now = now }
}

// withAfterFunc sets the timer that ends an acquisition's demand at its age
// limit (tests).
func withAfterFunc(f func(time.Duration, func()) func() bool) Option {
	return func(s *ScaleSetController) { s.afterFunc = f }
}

func WithDiskChecker(c DiskChecker) Option {
	return func(s *ScaleSetController) {
		s.diskChecker = c
	}
}

// WithCapacityAllocator shares a process-wide runner limit with other scale
// set controllers. The manager registers every scale set before starting any
// controller so minimum reservations are effective from the beginning.
func WithCapacityAllocator(a *capacity.Allocator) Option {
	return func(s *ScaleSetController) {
		if a != nil {
			s.capacity = a
		}
	}
}

// WithStateChange runs f (it must not block) whenever the controller is
// signalled, so the poll loop can re-read what this set advertises.
func WithStateChange(f func()) Option {
	return func(s *ScaleSetController) { s.stateChange = f }
}

// WithStartFailureNotifier coalesces recovery sweeps after a failed JIT
// request or provider start. Known IDs stay tracked for direct cleanup;
// unknown IDs require recovery discovery. notify must not block.
func WithStartFailureNotifier(notify func()) Option {
	return func(s *ScaleSetController) {
		s.startFailed = notify
	}
}

// NewScaleSetController creates a controller for one GitHub runner scale set.
// See WithDiskChecker for the optional pre-start capacity check.
func NewScaleSetController(scaleSetID, minRunners, maxRunners int, p provider.InstanceProvider, client ScaleSetClient, logger *slog.Logger, opts ...Option) *ScaleSetController {
	privateBroker := capacity.NewBroker(maxRunners)
	s := &ScaleSetController{
		scaleSetID:     scaleSetID,
		provider:       p,
		scalesetClient: client,
		minRunners:     minRunners,
		maxRunners:     maxRunners,
		logger:         logger,
		instances:      newInstanceState(),
		capacity:       privateBroker.Register("standalone", minRunners),
		reconcile:      make(chan struct{}, 1),
		retryConfig:    config.DefaultRetry(),
		now:            time.Now,
		afterFunc:      func(d time.Duration, f func()) func() bool { return time.AfterFunc(d, f).Stop },
	}
	for _, opt := range opts {
		opt(s)
	}
	s.workCtx, s.cancelWork = context.WithCancel(context.Background())
	s.drainStarted, s.startDrain = context.WithCancel(context.Background())
	s.workerWG.Add(1)
	go s.reconcileLoop()
	return s
}

// HandleDesiredRunnerCount records the latest demand and wakes the background
// reconciler. Provider and GitHub API I/O never blocks the listener callback.
// Completed runners are removed directly; fresh lower demand also converges
// surplus idle runners without preempting busy jobs.
func (s *ScaleSetController) HandleDesiredRunnerCount(ctx context.Context, count int) (int, error) {
	if s.draining.Load() {
		return s.instances.count(), nil
	}
	if err := ctx.Err(); err != nil {
		return s.instances.count(), err
	}
	s.desiredMu.Lock()
	s.desiredRunners = count
	s.desiredRevision++
	s.pendingCompletions = 0
	s.demandStale = false
	s.superseded = nil // these statistics count them
	s.desiredMu.Unlock()
	s.publishDemand(true)
	s.signalReconcile()
	// MessageHandler records this value as desired-runners. Reconciliation is
	// asynchronous, so report the bounded target rather than a timing-dependent
	// snapshot of instances that happen to be ready at callback return.
	return s.targetRunnerCount(), nil
}

// HandleJobStarted marks a runner as busy when a job is assigned.
func (s *ScaleSetController) HandleJobStarted(ctx context.Context, jobInfo *scaleset.JobStarted) error {
	s.logger.Debug(
		"Job started",
		slog.Int64("runnerRequestId", jobInfo.RunnerRequestID),
		slog.String("jobId", jobInfo.JobID),
		slog.String("runnerName", jobInfo.RunnerName),
	)
	if !s.instances.markBusy(jobInfo.RunnerName, jobRefFrom(&jobInfo.JobMessageBase)) {
		s.logger.Warn("Job started for unknown runner (already removed?)", slog.String("runnerName", jobInfo.RunnerName))
	} else {
		s.recordWorkSuccessFor(s.instances.attempt(jobInfo.RunnerName))
	}
	return nil
}

// HandleJobCompleted removes the runner after job finishes.
func (s *ScaleSetController) HandleJobCompleted(ctx context.Context, jobInfo *scaleset.JobCompleted) error {
	s.logger.Debug(
		"Job completed",
		slog.Int64("runnerRequestId", jobInfo.RunnerRequestID),
		slog.String("jobId", jobInfo.JobID),
		slog.String("runnerName", jobInfo.RunnerName),
	)

	// The runner leaves the count and the completion blocks scale-up in one
	// demand step: a demand published between them would see the set able
	// to scale with one runner fewer, and keep that value.
	s.demandMu.Lock()
	_, ready, ok := s.instances.markDone(jobInfo.RunnerName, reasonJobCompleted, jobInfo.Result)
	if s.afterMarkDone != nil {
		s.afterMarkDone()
	}
	if ok {
		s.desiredMu.Lock()
		s.pendingCompletions++
		s.desiredMu.Unlock()
	}
	s.demandMu.Unlock()
	if !ok {
		s.logger.Warn("Job completed for unknown runner (already removed?)", slog.String("runnerName", jobInfo.RunnerName))
		return nil
	}
	s.recordWorkSuccessFor(s.instances.attempt(jobInfo.RunnerName))
	if !ready {
		// The provider has started the runner but has not returned its instance
		// ID yet. startInstanceWithLease observes the removing phase and
		// completes cleanup.
		return nil
	}
	// Provider cleanup belongs to the background reconciler. The listener
	// acks a message only after it is handled, so blocking here would hold
	// back that ack and every later message. A failed removal is retried by
	// the reconciler, not by redelivering the message.
	s.signalReconcile()
	return nil
}

func (s *ScaleSetController) reconcileLoop() {
	defer s.workerWG.Done()
	for {
		select {
		case <-s.workCtx.Done():
			return
		case <-s.reconcile:
		}

		for s.reconcileOne() {
		}
	}
}

// reconcileOne claims at most one cleanup or starts at most one runner.
// Returning true asks the loop to immediately re-evaluate work; false means it
// should sleep until signalled.
func (s *ScaleSetController) reconcileOne() bool {
	if s.draining.Load() || s.workCtx.Err() != nil {
		return false
	}
	if id, ok := s.claimRegistration(); ok {
		s.cleanupWG.Add(1)
		go func() { defer s.cleanupWG.Done(); s.removeRegistration(s.workCtx, id) }()
		return true
	}
	if name, instanceID, ok := s.instances.claimRemoval(time.Now()); ok {
		s.cleanupWG.Add(1)
		go func() {
			defer s.cleanupWG.Done()
			s.removeClaimedInstance(s.workCtx, name, instanceID)
		}()
		return true
	}
	target, canScale := s.scaleTarget()
	if !canScale {
		return false
	}
	s.publishDemand(false)
	current := s.instances.count()
	if current > target && s.instances.markIdleAboveTarget(target) {
		return true
	}
	if current >= target {
		s.clearSatisfiedRetry(target)
		return false
	}
	if !s.retryAllowed() {
		return false
	}

	s.logger.Info("Scaling up runner",
		slog.Int("currentCount", current),
		slog.Int("desiredCount", target),
	)
	lease, err := s.acquireCapacity()
	if err != nil {
		// Abandoned for a signal (or shutdown): the loop picks the signal up,
		// claims any cleanup it announced, and retries the scale-up after.
		return false
	}
	// Demand may have changed while this scale set waited for host capacity.
	target, canScale = s.scaleTarget()
	if s.draining.Load() || !canScale || s.instances.count() >= target || !s.retryAllowed() {
		s.releaseLease(lease)
		return false
	}
	if _, err := s.startInstanceWithLease(s.workCtx, lease); err != nil {
		if s.workCtx.Err() == nil && !s.draining.Load() {
			s.logger.Error("Failed to start runner, will retry",
				slog.Any("error", err),
			)
		}
		return false
	}
	return true
}

func (s *ScaleSetController) targetRunnerCount() int {
	s.desiredMu.Lock()
	desired := s.desiredRunners
	s.desiredMu.Unlock()
	return min(s.maxRunners, s.minRunners+desired)
}

func (s *ScaleSetController) scaleTarget() (target int, canScale bool) {
	s.desiredMu.Lock()
	desired := s.desiredRunners
	canScale = s.pendingCompletions == 0 && !s.demandStale
	s.desiredMu.Unlock()
	return min(s.maxRunners, s.minRunners+desired), canScale
}

func (s *ScaleSetController) removeClaimedInstance(ctx context.Context, name, instanceID string) {
	removeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	s.collectFailure(removeCtx, name, instanceID)
	keep, err := s.deregister(removeCtx, name, instanceID)
	if keep {
		cancel()
		s.signalReconcile()
		return
	}
	if err == nil {
		err = s.provider.RemoveInstance(removeCtx, instanceID)
	}
	cancel()
	if err == nil {
		s.finishRemoval(name, instanceID)
		return
	}

	delay, tracked := s.instances.retryRemoval(name, instanceID, time.Now())
	if !tracked || ctx.Err() != nil {
		return
	}
	s.logger.Error("Failed to remove runner, will retry",
		slog.String("name", name),
		slog.Duration("retryIn", delay),
		slog.Any("error", err),
	)
	if !s.draining.Load() {
		time.AfterFunc(delay, s.signalReconcile)
	}
}

// deregister removes a runner that looks idle from GitHub before its instance
// is destroyed. GitHub assigns a job to a runner before the listener delivers
// JobStarted, sometimes minutes before, so local state can call a runner idle
// while it already holds a job. GitHub refuses to remove a runner with a job,
// which makes it the only reliable judge. keep reports that the runner holds a
// job and was restored to busy, so the caller must not destroy it.
func (s *ScaleSetController) deregister(ctx context.Context, name, instanceID string) (keep bool, err error) {
	runnerID, needed := s.instances.deregistration(name, instanceID)
	if !needed {
		return false, nil
	}
	if runnerID == 0 {
		// Current readiness failures can still hold jobs, even without the JIT
		// runner ID. Preserve them until work evidence or explicit shutdown.
		return false, errors.New("cannot safely deregister runner with unknown ID")
	}
	err = s.scalesetClient.RemoveRunner(ctx, int64(runnerID))
	switch {
	case err == nil, errors.Is(err, scaleset.RunnerNotFoundError):
		return false, nil
	case errors.Is(err, scaleset.JobStillRunningError):
		if !s.instances.restoreBusy(name, instanceID) {
			return false, nil // the job completed meanwhile
		}
		s.recordWorkSuccessFor(s.instances.attempt(name))
		s.logger.Info("Runner holds a job GitHub assigned before JobStarted arrived; keeping it",
			slog.String("name", name))
		return true, nil
	default:
		return false, fmt.Errorf("deregister runner %s: %w", name, err)
	}
}

func (s *ScaleSetController) signalReconcile() {
	if s.stateChange != nil {
		s.stateChange()
	}
	if s.draining.Load() {
		return
	}
	s.acquireMu.Lock()
	defer s.acquireMu.Unlock()
	if s.cancelAcquire != nil {
		s.cancelAcquire()
	}
	// Cancel the old wait before publishing the wakeup. Otherwise the worker
	// can consume this signal, start a new wait, and have that wait cancelled
	// by its own signal with no wakeup left to resume reconciliation.
	select {
	case s.reconcile <- struct{}{}:
	default:
	}
}

// acquireCapacity waits for a host capacity lease but gives up as soon as the
// reconciler is signalled. The signalled work is often a cleanup, and only the
// reconciler claims cleanups — including the one that would release the lease
// this wait is for — so waiting through a signal can deadlock the scale set.
func (s *ScaleSetController) acquireCapacity() (*capacity.Lease, error) {
	ctx, cancel := context.WithCancel(s.workCtx)
	defer cancel()
	s.acquireMu.Lock()
	s.cancelAcquire = cancel
	// A signal sent before cancelAcquire was set is still in the channel.
	signalled := len(s.reconcile) > 0
	s.acquireMu.Unlock()
	defer func() {
		s.acquireMu.Lock()
		s.cancelAcquire = nil
		s.acquireMu.Unlock()
	}()
	if signalled {
		return nil, context.Canceled
	}
	s.setCapacityWaiting(true)
	defer s.setCapacityWaiting(false)
	return s.capacity.Acquire(ctx)
}

func (s *ScaleSetController) startInstanceWithLease(ctx context.Context, lease *capacity.Lease) (string, error) {
	started := time.Now()
	name := provider.NewRunnerName()
	if !s.instances.reserve(name, lease) {
		s.releaseLease(lease)
		return "", fmt.Errorf("runner name collision: %s", name)
	}
	// The job has a slot and a runner now: drop it from demand at once.
	s.publishDemand(false)
	attempt := s.recordStartAttempt(started)
	s.instances.setAttempt(name, attempt)
	jitRunnerID := 0
	requestedJIT := false
	fail := func(reason string, err error) (string, error) {
		s.recordStartFailureFor(ctx, reason, attempt)
		if jitRunnerID > 0 {
			s.queueRegistration(name, jitRunnerID)
		}
		s.instances.failProvision(name)
		s.releaseLease(lease)
		if jitRunnerID > 0 {
			s.signalReconcile()
		}
		// Provisioning has ended; known registrations remain owned by the
		// direct cleanup queue, while a sweep may discover unknown IDs.
		if requestedJIT && s.startFailed != nil {
			s.startFailed()
		}
		return "", err
	}

	// Cheap statfs before committing to a job: a runner that fills the disk
	// mid-build can take the whole host down. Reclaim failures are logged,
	// never fatal — refusing to serve jobs is worse than a full disk warning.
	if s.diskChecker != nil {
		if need, err := s.diskChecker.NeedsReclaim(); err != nil {
			s.logger.Warn("Disk check failed, starting runner anyway", slog.Any("error", err))
		} else if need {
			s.logger.Info("Free space below threshold, reclaiming before starting runner")
			s.reclaimBeforeStart(ctx)
		}
	}

	if preflight, ok := s.provider.(provider.InstancePreflight); ok {
		if err := preflight.CheckStart(ctx); err != nil {
			return fail("provider_preflight_failed", err)
		}
	}

	requestedJIT = true
	jit, err := s.scalesetClient.GenerateJitRunnerConfig(
		ctx,
		&scaleset.RunnerScaleSetJitRunnerSetting{
			Name: name,
		},
		s.scaleSetID,
	)
	if err != nil {
		return fail("jit_config_failed", fmt.Errorf("failed to generate JIT config: %w", err))
	}

	if jit.Runner != nil {
		jitRunnerID = jit.Runner.ID
	}
	s.instances.setJIT(name, jit.EncodedJITConfig, jitRunnerID)
	instanceID, err := s.provider.StartInstance(ctx, name, jit.EncodedJITConfig)
	if err != nil {
		return fail("provider_start_failed", err)
	}

	runnerID := jitRunnerID
	ready, needsReadiness := s.provider.(provider.InstanceReadiness)
	readyCtx, cancelReady := context.WithCancel(s.workCtx)
	var removeNow, tracked bool
	if needsReadiness {
		removeNow, tracked = s.instances.markProvisioned(name, instanceID, runnerID, cancelReady)
	} else {
		cancelReady()
		removeNow, tracked = s.instances.markReady(name, instanceID, runnerID)
	}
	if !tracked {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		_ = s.provider.RemoveInstance(cleanCtx, instanceID)
		cancel()
		s.releaseLease(lease)
		return "", fmt.Errorf("runner %s was no longer tracked after provider start", name)
	}
	if !needsReadiness {
		s.recordStartSuccessFor(attempt)
	}
	s.logger.Info("Runner started",
		slog.String("name", name),
		slog.String("instanceID", instanceID),
		slog.Duration("startupTime", time.Since(started)),
	)
	if removeNow && !s.draining.Load() {
		cancelReady()
		// The background worker will observe the removing phase on its next
		// reconcile pass and perform provider cleanup.
		s.signalReconcile()
		return name, nil
	}
	if s.draining.Load() {
		cancelReady()
		if !removeNow {
			_, _, _ = s.instances.markDone(name, reasonDrain, "")
		}
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		keep, err := s.deregister(cleanCtx, name, instanceID)
		if keep {
			cancel()
			return name, nil // Drain waits for its job like any busy runner
		}
		if err == nil {
			err = s.provider.RemoveInstance(cleanCtx, instanceID)
		}
		cancel()
		if err != nil {
			return "", fmt.Errorf("remove runner started during shutdown: %w", err)
		}
		s.finishRemoval(name, instanceID)
		return name, nil
	}
	if watcher, ok := s.provider.(provider.InstanceWatcher); ok {
		s.observerWG.Add(1)
		go func() { defer s.observerWG.Done(); s.watchInstance(s.workCtx, watcher, name, instanceID) }()
	}
	if needsReadiness {
		s.observerWG.Add(1)
		go func() { defer cancelReady(); s.waitReady(readyCtx, ready, name, instanceID, attempt) }()
	}
	return name, nil
}

// preJobReclaimTimeout bounds the synchronous reclaim that
// startInstanceWithLease performs when free space is low. This is how long a
// job start may be delayed, so it is chosen against both edges rather than
// picked for roundness:
//
//   - It must comfortably exceed the cheapest, highest-value tier's real
//     cost, or the reclaim would time out before doing the one thing it is
//     best at. Pruning a large dangling-image backlog has taken about a
//     minute on a real host, so anything at or under that would routinely
//     be cut off mid-Tier1.
//   - It must stay small next to a reconcile burst that may perform the check
//     once per new runner. Reconciliation is off the listener path, but an
//     excessive bound would still delay usable capacity for queued jobs.
//
// Nothing is lost when the deadline cuts a sweep short: the guard's own
// periodic ticker and the four store sweepers reclaim the remainder on
// their normal schedules. The job starts either way — the spec's
// error-handling table is explicit that a reclaim timeout warns and
// proceeds, never refuses service.
const preJobReclaimTimeout = 2 * time.Minute

// reclaimBeforeStart runs the disk guard's sweep under preJobReclaimTimeout.
// The individual stores carry their own 10-minute bounds, but nothing bounds
// the aggregate: a sweep walks every store on every filesystem, so without
// this the sum of those bounds is what a job start could wait for.
func (s *ScaleSetController) reclaimBeforeStart(ctx context.Context) {
	s.reclaimBeforeStartWith(ctx, preJobReclaimTimeout)
}

// reclaimBeforeStartWith is the testable core: it sweeps under the supplied
// timeout, so a test can drive the deadline path without waiting out
// preJobReclaimTimeout for real.
func (s *ScaleSetController) reclaimBeforeStartWith(ctx context.Context, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if err := s.diskChecker.Sweep(ctx); err != nil {
		s.logger.Warn("Reclaim before runner start failed", slog.Any("error", err))
	}
	// Only the deadline is worth reporting: a cancelled parent means the
	// process is shutting down, which is not a reclaim problem.
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		s.logger.Warn("Reclaim before runner start timed out, starting runner anyway",
			slog.Duration("timeout", timeout))
	}
}

func (s *ScaleSetController) watchInstance(ctx context.Context, watcher provider.InstanceWatcher, name, instanceID string) {
	for {
		err := watcher.WaitInstance(ctx, instanceID)
		if ctx.Err() != nil || !s.instances.contains(name, instanceID) {
			return
		}
		if err == nil {
			break
		}
		s.logger.Warn("Runner monitor failed; retrying", slog.String("name", name), slog.Any("error", err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
	s.handleExit(ctx, name, instanceID)
}

func (s *ScaleSetController) handleExit(ctx context.Context, name, instanceID string) {
	s.desiredMu.Lock()
	crashRevision := s.desiredRevision
	s.desiredMu.Unlock()
	attempt, unassigned, worked, removed := s.instances.markExited(name, instanceID)
	if !removed {
		return // normal JobCompleted path already removed it from state
	}
	s.desiredMu.Lock()
	// Do not overwrite a desired callback that arrived after the crash was
	// observed. Otherwise establish the barrier before releasing capacity, so
	// a controller waiting in Acquire cannot wake and scale from stale demand.
	if s.desiredRevision == crashRevision {
		s.demandStale = true
	}
	s.desiredMu.Unlock()
	if unassigned {
		s.recordStartFailureFor(s.workCtx, "runner_exited_before_ready", attempt)
		// The pool learns the start wait now, not at the removal's end: a
		// high set waiting to retry holds no slot back from a lower class.
		s.publishDemand(false)
	} else if worked {
		s.runtimeMu.Lock()
		s.runtime.UnexpectedExits++
		s.runtimeMu.Unlock()
	}
	s.logger.Warn("Runner exited before job completion; scheduling cleanup", slog.String("name", name))

	// Wake cleanup/accounting, but wait for a fresh desired-count callback
	// before replacing the runner. The previous desired value may still include
	// the job that was running on this now-dead runner.
	s.signalReconcile()
}

// Drain stops taking new work and waits for in-flight jobs and runner cleanup.
// From its start the set advertises 0 and acquires no offered job (the poll
// loop and MessageHandler read Draining).
// Apparently idle runners are deregistered before their instances are removed,
// so GitHub can retain runners it assigned before JobStarted arrived. Failed
// cleanup is retried until it succeeds or ctx expires.
//
// The listener must remain running while this method waits: JobCompleted
// messages delivered through the listener are what move busy runners to zero.
// The caller should cancel the listener only after Drain returns, then invoke
// Shutdown to force-remove anything left after a deadline or removal failure.
func (s *ScaleSetController) Drain(ctx context.Context) error {
	s.draining.Store(true)
	s.startDrain()
	if s.stateChange != nil {
		s.stateChange() // the poll loop re-reads what this set takes: nothing
	}
	s.stopWork()
	started := time.Now()

	// Let cancellation unwind a capacity wait or provider start before taking
	// the idle snapshot. The state transition to removing is atomic with
	// HandleJobStarted's idle→busy transition, preserving the drain boundary.
	if err := s.waitWorker(ctx); err != nil {
		return err
	}
	s.instances.idleForRemoval()

	_, busy := s.instances.counts()
	s.logger.Info("Draining runners", slog.Int("busy", busy), slog.Int("pendingRegistrations", s.registrationCount()))

	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	progress := time.NewTicker(30 * time.Second)
	defer progress.Stop()

	for {
		// Reconciliation has stopped, so drain owns cleanup, including retries
		// left by a scale-down or startup cancelled by stopWork.
		for ctx.Err() == nil {
			name, instanceID, ok := s.instances.claimRemoval(time.Now())
			if !ok {
				break
			}
			s.removeClaimedInstance(ctx, name, instanceID)
		}
		_, _, busy, removing := s.instances.lifecycleCounts()
		if busy == 0 && removing == 0 {
			// Registration-only failures cannot keep jobs alive locally. Leave
			// them for Shutdown's bounded final pass and optional crash recovery.
			s.logger.Info("Runner drain complete", slog.Duration("waited", time.Since(started)), slog.Int("pendingRegistrations", s.registrationCount()))
			return nil
		}

		select {
		case <-ctx.Done():
			s.logger.Warn("Runner drain ended before all jobs completed",
				slog.Int("pendingRegistrations", s.registrationCount()),
				slog.Int("busy", busy),
				slog.Int("removing", removing),
				slog.Duration("waited", time.Since(started)),
				slog.Any("error", ctx.Err()))
			return ctx.Err()
		case <-poll.C:
		case <-progress.C:
			s.logger.Info("Waiting for runner drain",
				slog.Int("pendingRegistrations", s.registrationCount()),
				slog.Int("busy", busy),
				slog.Int("removing", removing),
				slog.Duration("waited", time.Since(started)))
		}
	}
}

// Draining reports whether the controller has stopped taking new work.
func (s *ScaleSetController) Draining() bool { return s.draining.Load() }

// untilDrain returns a context derived from ctx that also ends when the
// drain starts.
func (s *ScaleSetController) untilDrain(ctx context.Context) (context.Context, context.CancelFunc) {
	c, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.drainStarted, func() {
		if s.beforeDrainCancel != nil {
			s.beforeDrainCancel()
		}
		cancel()
	})
	return c, func() { stop(); cancel() }
}

// Shutdown force-removes all managed runners in parallel.
// The provided context should already be detached from cancellation
// (e.g. via context.WithoutCancel); this method adds a timeout to
// prevent hanging if a provider operation is unresponsive.
func (s *ScaleSetController) Shutdown(ctx context.Context) {
	s.logger.Info("Shutting down runners")
	s.draining.Store(true)
	s.startDrain()
	s.stopWork()
	s.stopExpiryTimer()

	shutdownCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_ = s.waitWorker(shutdownCtx)

	var wg sync.WaitGroup
	removeRunner := func(name string, instance managedInstance) {
		if instance.id == "" {
			instance.lease.Release()
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer instance.lease.Release()
			s.logger.Debug("Removing runner", slog.String("name", name))
			if err := s.provider.RemoveInstance(shutdownCtx, instance.id); err != nil {
				s.logger.Error("Failed to remove runner", slog.String("name", name), slog.Any("error", err))
				return
			}
			s.logRemoved(name, instance.id, reasonShutdown, instance.job)
		}()
	}

	for name, instance := range s.instances.detachAll() {
		removeRunner(name, instance)
	}

	wg.Wait()
	s.flushRegistrations(shutdownCtx)
	s.provider.Shutdown(shutdownCtx)
}

func (s *ScaleSetController) stopWork() {
	s.stopOnce.Do(func() { s.cancelWork(); s.runtimeMu.Lock(); s.clearRetryLocked(); s.runtimeMu.Unlock() })
}

func (s *ScaleSetController) waitWorker(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.workerWG.Wait()
		// Once the worker has stopped, no new cleanup goroutines can be added.
		s.cleanupWG.Wait()
		s.observerWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *ScaleSetController) finishRemoval(name, instanceID string) {
	removed, ok := s.instances.finishRemoval(name, instanceID)
	if !ok {
		return
	}
	s.releaseLease(removed.lease)
	s.logRemoved(name, instanceID, removed.reason, removed.job)
	s.signalReconcile()
}

// logRemoved is the one "Runner removed" line every departure emits. It names
// the job the runner served when it had one, so an operator can tie the
// instance back to a workflow run without cross-referencing debug output.
func (s *ScaleSetController) logRemoved(name, instanceID, reason string, job jobRef) {
	attrs := []any{
		slog.String("name", name),
		slog.String("instanceID", instanceID),
		slog.String("reason", reason),
	}
	if job.id != "" {
		attrs = append(attrs,
			slog.String("jobId", job.id),
			slog.String("repo", job.repo),
			slog.Int64("workflowRunId", job.runID),
			slog.String("job", job.name),
		)
		if job.result != "" {
			attrs = append(attrs, slog.String("result", job.result))
		}
	}
	s.logger.Info("Runner removed", attrs...)
}

// jobRefFrom keeps the fields of a scale set job message that identify the
// job to a human: which repository and run it belongs to and what it is called.
func jobRefFrom(m *scaleset.JobMessageBase) jobRef {
	repo := m.RepositoryName
	if m.OwnerName != "" {
		repo = m.OwnerName + "/" + repo
	}
	return jobRef{id: m.JobID, name: m.JobDisplayName, repo: repo, runID: m.WorkflowRunID}
}

// HasRunner reports whether the controller tracks a runner of this name in
// any phase, including pending registration-only cleanup. Both state stores
// are read under their locks. startInstanceWithLease reserves a name before
// it asks GitHub for the JIT registration, so each new registration is local
// before it exists on GitHub.
func (s *ScaleSetController) HasRunner(name string) bool {
	return s.instances.hasName(name) || s.hasPendingRegistration(name)
}

// InstanceCounts returns the number of idle and busy runners.
func (s *ScaleSetController) InstanceCounts() (idle, busy int) {
	return s.instances.counts()
}

// InstanceLifecycleCounts exposes the complete controller state machine for
// health reporting without changing the older idle/busy counter contract.
func (s *ScaleSetController) InstanceLifecycleCounts() (provisioning, idle, busy, removing int) {
	return s.instances.lifecycleCounts()
}

// OwnInUse is what this set holds for advertising: provisioning, idle and
// busy runners, not those in removal.
func (s *ScaleSetController) OwnInUse() int {
	provisioning, idle, busy, _ := s.instances.lifecycleCounts()
	return provisioning + idle + busy
}

// acquiredMaxAge bounds how long an acquired job no statistics, start or
// completion confirmed counts as demand.
const acquiredMaxAge = 10 * time.Minute

// publishDemand tells the pool how many runners this set wants and has no
// slot for: min(max, min + desired + acquired jobs not in the statistics
// yet + jobs being acquired) - runners, from the desired and runner counts
// of the last pass that could scale. first marks a desired count read from
// GitHub.
func (s *ScaleSetController) publishDemand(first bool) {
	s.demandMu.Lock()
	defer s.demandMu.Unlock()
	count := s.instances.count()
	s.desiredMu.Lock()
	if s.pendingCompletions == 0 && !s.demandStale {
		s.demandDesired, s.demandCount = s.desiredRunners, count
	}
	now := s.now()
	expired := 0
	if !s.handoff {
		expired = expireAcquired(s.acquired, now) + expireAcquired(s.superseded, now)
	}
	pending := len(s.acquired) + len(s.superseded) + len(s.acquiring)
	n := min(s.maxRunners, s.minRunners+s.demandDesired+pending) - s.demandCount
	s.armExpiryLocked(now)
	s.desiredMu.Unlock()
	s.runtimeMu.Lock()
	s.runtime.ExpiredAcquisitions += int64(expired)
	startWait := s.runtime.NextRetryAt
	s.runtimeMu.Unlock()
	// A set waiting to retry a failed start cannot take a slot now, so it
	// holds none back from a lower class (its demand still bars dvitest).
	s.capacity.SetStartWait(startWait)
	if expired > 0 {
		s.logger.Warn("Acquired jobs no message confirmed in 10 minutes no longer count as waiting for a slot",
			slog.Int("jobs", expired))
	}
	if first {
		s.capacity.SetDemand(n)
	} else {
		s.capacity.UpdateDemand(n)
	}
}

// releaseLease gives a lease back after demand is recomputed, so a dvitest
// claim at the release sees a CI job that is still waiting.
func (s *ScaleSetController) releaseLease(l *capacity.Lease) {
	s.publishDemand(false)
	l.Release()
}

// armExpiryLocked keeps one timer armed for the oldest acquired job's age
// limit, whose publish expires it with no other event (a reconnect outage
// makes none); none while no acquired job is left. Under desiredMu.
func (s *ScaleSetController) armExpiryLocked(now time.Time) {
	var next time.Time
	for _, jobs := range []map[int64]time.Time{s.acquired, s.superseded} {
		for _, at := range jobs {
			if deadline := at.Add(acquiredMaxAge); next.IsZero() || deadline.Before(next) {
				next = deadline
			}
		}
	}
	if s.expiryOff {
		next = time.Time{}
	}
	if next.Equal(s.expiryAt) {
		return
	}
	if s.stopExpiry != nil {
		s.stopExpiry()
		s.stopExpiry = nil
	}
	s.expiryAt = next
	if !next.IsZero() {
		s.stopExpiry = s.afterFunc(next.Sub(now), func() { s.publishDemand(false) })
	}
}

// stopExpiryTimer stops the expiry timer for good (Shutdown).
func (s *ScaleSetController) stopExpiryTimer() {
	s.desiredMu.Lock()
	s.expiryOff = true
	s.armExpiryLocked(s.now())
	s.desiredMu.Unlock()
}

func expireAcquired(jobs map[int64]time.Time, now time.Time) int {
	n := 0
	for id, at := range jobs {
		if now.Sub(at) >= acquiredMaxAge {
			delete(jobs, id)
			n++
		}
	}
	return n
}

// BeginAcquire counts the jobs of an AcquireJobs call about to start as
// demand: GitHub may assign them before its answer comes back.
func (s *ScaleSetController) BeginAcquire(requestIDs []int64) {
	s.desiredMu.Lock()
	s.acquiring = slices.Clone(requestIDs)
	s.desiredMu.Unlock()
	s.publishDemand(false)
}

// NoteAcquired ends the AcquireJobs call in flight, in one update: the jobs
// GitHub gave (requestIDs) stay demand until a later message's statistics
// count them (SupersedeAcquired, then its desired count), the job starts or
// ends on a runner (EndAcquired), or 10 minutes pass; the others drop.
func (s *ScaleSetController) NoteAcquired(requestIDs []int64) {
	s.desiredMu.Lock()
	inFlight := len(s.acquiring) > 0
	s.acquiring = nil
	if len(requestIDs) > 0 && s.acquired == nil {
		s.acquired = map[int64]time.Time{}
	}
	for _, id := range requestIDs {
		s.acquired[id] = s.now()
	}
	s.desiredMu.Unlock()
	if inFlight || len(requestIDs) > 0 {
		s.publishDemand(false)
	}
}

// handledBefore reports whether the starts and completions of the message
// with this key were applied already (its acquire or its DELETE failed,
// and it came again). An empty key is never handled before.
func (s *ScaleSetController) handledBefore(key string) bool {
	s.desiredMu.Lock()
	defer s.desiredMu.Unlock()
	return key != "" && s.handled == key
}

// markHandled records that the starts and completions of the message with
// this key are applied; done clears it once that message is acked.
// Another message, the initial one included, leaves the record alone.
func (s *ScaleSetController) markHandled(key string, done bool) {
	if key == "" {
		return
	}
	s.desiredMu.Lock()
	if !done {
		s.handled = key
	} else if s.handled == key {
		s.handled = ""
	}
	s.desiredMu.Unlock()
}

// SupersedeAcquired marks the acquired jobs a newer message's statistics
// count. They stay demand until that message's desired count is applied,
// which replaces them in one update; call it before that message's own
// acquire, and EndHandoff once that message is done. It publishes nothing.
func (s *ScaleSetController) SupersedeAcquired() {
	s.desiredMu.Lock()
	if len(s.acquired) > 0 && s.superseded == nil {
		s.superseded = map[int64]time.Time{}
	}
	for id, at := range s.acquired {
		s.superseded[id] = at
	}
	s.acquired = nil
	s.handoff = true
	s.desiredMu.Unlock()
	if s.inHandoff != nil {
		s.inHandoff()
	}
}

// EndHandoff closes the handoff SupersedeAcquired opened, once its message
// is done, applied or not. If its desired count was not applied (an error,
// or a draining set), the jobs still waiting may be due: publish, so they
// expire and the timer is armed again.
func (s *ScaleSetController) EndHandoff() {
	s.desiredMu.Lock()
	open := s.handoff
	s.handoff = false
	left := len(s.acquired) + len(s.superseded)
	s.desiredMu.Unlock()
	if open && left > 0 {
		s.publishDemand(false)
	}
}

// EndAcquired drops one acquired job: a runner has it, or it ended.
func (s *ScaleSetController) EndAcquired(requestID int64) {
	s.desiredMu.Lock()
	_, ok := s.acquired[requestID]
	_, old := s.superseded[requestID]
	delete(s.acquired, requestID)
	delete(s.superseded, requestID)
	s.desiredMu.Unlock()
	if ok || old {
		s.publishDemand(false)
	}
}
