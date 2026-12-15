package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/google/uuid"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/health"
	"github.com/ysya/runscaler/internal/provider"
	"github.com/ysya/runscaler/internal/slots"
)

// fakeGitHub records every GitHub-facing call of a set's run, in order, and
// runs first at the first of them.
type fakeGitHub struct {
	mu         sync.Mutex
	calls      []string
	first      func(call string)
	failEnsure int
	polled     chan int // the capacity of each GetMessage
	idleFirst  bool     // the first GetMessage answers at once, idle
	gets       int
	onEnsure   func(context.Context) // runs inside GetRunnerScaleSet
	// messages, when set, answers GetMessage (after idleFirst's idle one).
	messages  chan *scaleset.RunnerScaleSetMessage
	onAcquire func() // runs inside AcquireJobs
	onDelete  func() // runs inside DeleteMessage (Scale returned)
	jit       bool   // GenerateJitRunnerConfig answers
	// jobRunning, when set and true, makes RemoveRunner refuse as GitHub
	// does for a runner that holds a job.
	jobRunning func() bool
}

func newFakeGitHub() *fakeGitHub { return &fakeGitHub{polled: make(chan int, 16)} }

func (g *fakeGitHub) record(call string) {
	g.mu.Lock()
	first := len(g.calls) == 0
	g.calls = append(g.calls, call)
	hook := g.first
	g.mu.Unlock()
	if first && hook != nil {
		hook(call)
	}
}

func (g *fakeGitHub) GetRunnerGroupByName(_ context.Context, name string) (*scaleset.RunnerGroup, error) {
	g.record("GetRunnerGroupByName")
	return &scaleset.RunnerGroup{ID: 1, Name: name}, nil
}

func (g *fakeGitHub) GetRunnerScaleSet(ctx context.Context, _ int, name string) (*scaleset.RunnerScaleSet, error) {
	g.record("GetRunnerScaleSet")
	if g.onEnsure != nil {
		g.onEnsure(ctx)
	}
	g.mu.Lock()
	fail := g.failEnsure > 0
	if fail {
		g.failEnsure--
	}
	g.mu.Unlock()
	if fail {
		return nil, errors.New(`request failed(status="503 Service Unavailable")`)
	}
	return &scaleset.RunnerScaleSet{ID: 7, Name: name}, nil
}

func (g *fakeGitHub) ListRunnerScaleSets(context.Context, int) ([]scaleset.RunnerScaleSet, error) {
	g.record("ListRunnerScaleSets")
	return nil, nil
}

func (g *fakeGitHub) CreateRunnerScaleSet(_ context.Context, rs *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error) {
	g.record("CreateRunnerScaleSet")
	c := *rs
	c.ID = 7
	return &c, nil
}

func (g *fakeGitHub) UpdateRunnerScaleSet(_ context.Context, id int, rs *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error) {
	g.record("UpdateRunnerScaleSet")
	u := *rs
	u.ID = id
	return &u, nil
}

func (g *fakeGitHub) DeleteRunnerScaleSet(context.Context, int) error {
	g.record("DeleteRunnerScaleSet")
	return nil
}

func (g *fakeGitHub) GenerateJitRunnerConfig(_ context.Context, setting *scaleset.RunnerScaleSetJitRunnerSetting, _ int) (*scaleset.RunnerScaleSetJitRunnerConfig, error) {
	g.record("GenerateJitRunnerConfig")
	if g.jit {
		return &scaleset.RunnerScaleSetJitRunnerConfig{Runner: &scaleset.RunnerReference{ID: 1, Name: setting.Name}, EncodedJITConfig: "jit"}, nil
	}
	return nil, errors.New("no runner in this test")
}

func (g *fakeGitHub) RemoveRunner(context.Context, int64) error {
	g.record("RemoveRunner")
	if g.jobRunning != nil && g.jobRunning() {
		return scaleset.JobStillRunningError
	}
	return nil
}

func (g *fakeGitHub) GetRunner(context.Context, int) (*scaleset.RunnerReference, error) {
	g.record("GetRunner")
	return nil, nil
}

func (g *fakeGitHub) SetSystemInfo(scaleset.SystemInfo) {}

func (g *fakeGitHub) openSession(context.Context, int, string) (sessionClient, error) {
	g.record("openSession")
	return &fakeGitHubSession{g: g}, nil
}

type fakeGitHubSession struct{ g *fakeGitHub }

func (s *fakeGitHubSession) Session() scaleset.RunnerScaleSetSession {
	return scaleset.RunnerScaleSetSession{SessionID: uuid.New(), Statistics: &scaleset.RunnerScaleSetStatistic{}}
}

func (s *fakeGitHubSession) GetMessage(ctx context.Context, _, capacity int) (*scaleset.RunnerScaleSetMessage, error) {
	s.g.record("GetMessage")
	select {
	case s.g.polled <- capacity:
	default:
	}
	s.g.mu.Lock()
	s.g.gets++
	idle := s.g.idleFirst && s.g.gets == 1
	s.g.mu.Unlock()
	if idle {
		return nil, nil
	}
	if s.g.messages != nil {
		select {
		case m := <-s.g.messages:
			return m, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (s *fakeGitHubSession) DeleteMessage(context.Context, int) error {
	if s.g.onDelete != nil {
		s.g.onDelete()
	}
	return nil
}

func (s *fakeGitHubSession) AcquireJobs(_ context.Context, ids []int64) ([]int64, error) {
	if s.g.onAcquire != nil {
		s.g.onAcquire()
	}
	if s.g.messages != nil {
		return ids, nil
	}
	return nil, nil
}
func (s *fakeGitHubSession) Close(context.Context) error { return nil }

// seqFixture is runManager's start with a real broker, a real served pool
// and real set controllers, and fakes for images, GitHub and the version
// check.
type seqFixture struct {
	*poolFixture
	gh       *fakeGitHub
	seq      startSequence
	mu       sync.Mutex
	atPull   []string // `state` asked at each image pull
	atFirst  string   // `state` asked at the first GitHub call
	asked    chan struct{}
	pulls    int
	failPull int
}

func newSeqFixture(t *testing.T, concurrent, maxRunners int) *seqFixture {
	f := &seqFixture{poolFixture: newPoolFixture(t), gh: newFakeGitHub(), asked: make(chan struct{})}
	f.gh.first = func(string) {
		state := f.ask("state")
		f.mu.Lock()
		f.atFirst = state
		f.mu.Unlock()
		close(f.asked)
	}
	ss := config.ScaleSetConfig{ScaleSetName: "gate", MaxRunners: maxRunners, SweepMode: config.SweepModeOff}
	rt := &scaleSetRuntime{index: 0, config: ss, maxRunners: maxRunners, docker: &dockerRuntime{}, logger: slog.New(slog.DiscardHandler)}
	logger := slog.New(slog.DiscardHandler)
	f.seq = startSequence{
		cfg:        config.Config{Concurrent: concurrent, Slots: f.sc, LogLevel: "info", LogFormat: "text"},
		runtimes:   []*scaleSetRuntime{rt},
		slots:      slotPoolDeps{fs: f.fs, checker: f.checker, logger: logger},
		drain:      newDrainSignal(),
		logger:     logger,
		setupRetry: 10 * time.Millisecond,
		prepare: func(context.Context) error {
			state := f.ask("state")
			f.mu.Lock()
			defer f.mu.Unlock()
			f.atPull = append(f.atPull, state)
			f.pulls++
			if f.pulls <= f.failPull {
				return errors.New("pull: registry unreachable")
			}
			return nil
		},
		services: func(*capacity.Broker, *poolHealth) (managerDeps, func(), error) {
			return managerDeps{drainTimeout: time.Second}, func() {}, nil
		},
		deps: func(d managerDeps) managerDeps {
			d.newClient = func(*scaleSetRuntime) (setClient, error) { return f.gh, nil }
			d.versionCheck = func(context.Context, *slog.Logger) { f.gh.record("versionCheck") }
			return d
		},
	}
	return f
}

// run starts the sequence and returns once the set has polled once, with
// the capacity that poll carried.
func (f *seqFixture) run(t *testing.T) (polled int, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.seq.start(ctx) }()
	select {
	case polled = <-f.gh.polled:
	case err := <-done:
		cancel()
		t.Fatalf("the start ended before the set polled: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("the set never polled")
	}
	return polled, func() error { cancel(); return <-done }
}

// The pool serves `state`, with the reserved marker counted, before the
// first image pull and before the first GitHub call. (Codex r1 P2-1, Opus
// r1 P2-2)
func TestStartServesThePoolBeforeAnyPullOrGitHubCall(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	f.scope("kept", true)
	_, stop := f.run(t)
	// The first GitHub call may be the version check, on its own goroutine.
	select {
	case <-f.asked:
	case <-time.After(5 * time.Second):
		t.Fatal("no GitHub call was made")
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.atPull) == 0 || f.atPull[0] != "1 0 1 2" {
		t.Fatalf("state at the first image pull: %q, want the reserved slot counted", f.atPull)
	}
	if f.atFirst != "1 0 1 2" {
		t.Fatalf("state at the first GitHub call: %q, want the reserved slot counted", f.atFirst)
	}
}

// The set's GetMessage carries what it can get now through the real
// controller and listener wiring: own in use + free, not max-runners.
func TestASetAdvertisesOwnInUseThroughTheRealWiring(t *testing.T) {
	for _, full := range []bool{true, false} {
		f := newSeqFixture(t, 2, 4)
		if full {
			f.scope("d1", true)
			f.scope("d2", true)
		}
		polled, stop := f.run(t)
		_ = stop()
		want := 2
		if full {
			want = 0
		}
		if polled != want {
			t.Fatalf("dvitest holds the pool=%v: GetMessage carried %d, want %d (not max-runners 4)", full, polled, want)
		}
	}
}

// An image pull that fails keeps the pool served and is retried; without a
// pool it stops the start as before.
func TestAFailedPullIsRetriedWhileThePoolServes(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	f.failPull = 1
	f.scope("kept", true)
	_, stop := f.run(t)
	_ = stop()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pulls != 2 || f.atPull[1] != "1 0 1 2" {
		t.Fatalf("pulls %d, state at the retry %q: want a retry with the pool still serving", f.pulls, f.atPull)
	}

	g := newSeqFixture(t, 2, 2)
	g.failPull = 1
	g.seq.cfg.Slots = config.SlotsConfig{}
	if err := startWithin(t, g.seq, 2*time.Second); err == nil {
		t.Fatal("control: with no pool a failed pull stops the start")
	}
}

// A transient GitHub error while the set registers keeps the pool served
// and is retried; without a pool it stops the start as before.
func TestATransientSetSetupErrorIsRetriedWhileThePoolServes(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	f.gh.failEnsure = 1
	f.scope("kept", true)
	_, stop := f.run(t)
	if got := f.ask("state"); got != "1 0 1 2" {
		t.Fatalf("state after the failed setup: %q", got)
	}
	_ = stop()

	g := newSeqFixture(t, 2, 2)
	g.gh.failEnsure = 1
	g.seq.cfg.Slots = config.SlotsConfig{}
	if err := startWithin(t, g.seq, 2*time.Second); err == nil {
		t.Fatal("control: with no pool a setup error stops the start")
	}
}

// A drain during the setup retries ends the start.
func TestADrainEndsTheSetupRetries(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	f.failPull = 1 << 30
	drain := newDrainSignal()
	f.seq.drain = drain
	done := make(chan error, 1)
	go func() { done <- f.seq.start(context.Background()) }()
	time.Sleep(50 * time.Millisecond)
	drain.request()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("a drain must end the setup retries")
	}
}

// startWithin runs a start that must end by itself, and fails the test when
// it does not end in d.
func startWithin(t *testing.T, seq startSequence, d time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- seq.start(ctx) }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		cancel()
		<-done
		t.Fatal("the start did not end by itself")
		return nil
	}
}

// The Tart guest limits, known only after prepare, can lower max-runners;
// the implicit host total follows them.
func TestTheLimitFollowsTheGuestLimitsAfterPrepare(t *testing.T) {
	f := newSeqFixture(t, 0, 4)
	pull := f.seq.prepare
	f.seq.prepare = func(ctx context.Context) error {
		f.seq.runtimes[0].maxRunners = 2
		return pull(ctx)
	}
	_, stop := f.run(t)
	got := f.ask("state")
	_ = stop()
	if f.atPull[0] != "0 0 0 4" || got != "0 0 0 2" {
		t.Fatalf("state during prepare %q, after %q: want limit 4 then 2", f.atPull[0], got)
	}
}

// A pool that cannot serve stops the start before any pull or GitHub call.
func TestAPoolThatCannotServeStopsTheStart(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	f.seq.cfg.Slots.Socket = filepath.Join(t.TempDir(), "absent", "broker.sock")
	if err := startWithin(t, f.seq, 2*time.Second); err == nil {
		t.Fatal("a pool that cannot serve must stop the start")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pulls != 0 || len(f.gh.calls) != 0 {
		t.Fatalf("pulls %d, GitHub calls %v: want none", f.pulls, f.gh.calls)
	}
}

// The hold after a freed slot waits for each set's poll after the release;
// a set's real poll loop tells the broker. A slot freed before the set
// polls, hold-seconds 1, hold-max 600: once the set's first poll is
// answered, the hold ends after 1 s. (Codex r2 P1-2)
func TestTheSetsPollsEndTheHold(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	one, most := 1, 600
	f.seq.cfg.Slots.HoldSeconds, f.seq.cfg.Slots.HoldMaxSeconds = &one, &most
	f.gh.idleFirst = true
	services := f.seq.services
	f.seq.services = func(b *capacity.Broker, ph *poolHealth) (managerDeps, func(), error) {
		b.Reserve().Release() // a slot frees before any poll
		return services(b, ph)
	}
	_, stop := f.run(t)
	defer func() { _ = stop() }()
	deadline := time.Now().Add(3 * time.Second)
	for f.ask("state") != "0 0 0 2" {
		if time.Now().After(deadline) {
			t.Fatalf("state %q: the set's answered poll must end the hold after 1 s", f.ask("state"))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A slot pool socket that stops serving stops the manager, loud: the start
// returns its error. (Codex r2 P2-5)
func TestAPoolSocketFailureStopsTheManager(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	fail := make(chan error, 1)
	f.seq.slots.listen = func(path string) (slots.Acceptor, error) {
		ln, err := slots.Listen(path)
		if err != nil {
			return nil, err
		}
		return &failingAcceptor{UnixListener: ln, fail: fail}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.seq.start(ctx) }()
	select {
	case <-f.gh.polled:
	case <-time.After(5 * time.Second):
		t.Fatal("the set never polled")
	}
	bad := errors.New("accept: invalid argument")
	fail <- bad
	select {
	case err := <-done:
		if !errors.Is(err, bad) {
			t.Fatalf("the start returned %v, want the socket's error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a dead slot pool socket must stop the manager")
	}
}

// failingAcceptor serves until fail gets an error, then answers it.
type failingAcceptor struct {
	*net.UnixListener
	fail chan error
}

func (a *failingAcceptor) AcceptUnix() (*net.UnixConn, error) {
	type res struct {
		c   *net.UnixConn
		err error
	}
	got := make(chan res, 1)
	go func() { c, err := a.UnixListener.AcceptUnix(); got <- res{c, err} }()
	select {
	case r := <-got:
		return r.c, r.err
	case err := <-a.fail:
		return nil, err
	}
}

// The first SIGTERM (the drain) cancels a setup step in flight and stops
// every later one: no image pull, registration or poll runs on after it.
// Running CI jobs keep their drain (TestDrain* in main_test.go). (Codex r2
// P2-4)
func TestADrainCancelsAPullInFlight(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	drain := newDrainSignal()
	f.seq.drain = drain
	cancelled := make(chan bool, 1)
	f.seq.prepare = func(ctx context.Context) error {
		drain.request()
		select {
		case <-ctx.Done():
			cancelled <- true
			return ctx.Err()
		case <-time.After(3 * time.Second):
			cancelled <- false
			return nil
		}
	}
	if err := startWithin(t, f.seq, 5*time.Second); err != nil {
		t.Fatalf("a drained start: %v", err)
	}
	if !<-cancelled {
		t.Fatal("the drain must cancel the pull in flight")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.gh.calls) != 0 {
		t.Fatalf("GitHub calls after the drain: %v", f.gh.calls)
	}
}

func TestADrainDuringASuccessfulPullStopsTheStart(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	drain := newDrainSignal()
	f.seq.drain = drain
	f.seq.prepare = func(context.Context) error { drain.request(); return nil }
	services := 0
	inner := f.seq.services
	f.seq.services = func(b *capacity.Broker, ph *poolHealth) (managerDeps, func(), error) {
		services++
		return inner(b, ph)
	}
	if err := startWithin(t, f.seq, 5*time.Second); err != nil {
		t.Fatalf("a drained start: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if services != 0 || len(f.gh.calls) != 0 {
		t.Fatalf("services %d, GitHub calls %v after the drain; want none", services, f.gh.calls)
	}
}

func TestADrainCancelsARegistrationInFlight(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	drain := newDrainSignal()
	f.seq.drain = drain
	cancelled := make(chan bool, 1)
	f.gh.onEnsure = func(ctx context.Context) {
		drain.request()
		select {
		case <-ctx.Done():
			cancelled <- true
		case <-time.After(3 * time.Second):
			cancelled <- false
		}
	}
	if err := startWithin(t, f.seq, 5*time.Second); err != nil {
		t.Fatalf("a drained start: %v", err)
	}
	if !<-cancelled {
		t.Fatal("the drain must cancel the registration in flight")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.gh.calls {
		if c == "openSession" || c == "GetMessage" {
			t.Fatalf("GitHub calls %v: no session after the drain", f.gh.calls)
		}
	}
}

// While a set's registration is retried, /readyz answers 503 and /healthz
// names the set, the step and the last error; once it succeeds the set
// goes ready. (Opus r2 P2-2)
func TestASetupRetryShowsInHealth(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	f.gh.failEnsure = 1 << 30
	hs := health.NewHealthServer(0, "test", slog.New(slog.DiscardHandler))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = hs.Serve(ln) }()
	defer func() { _ = hs.Shutdown(context.Background()) }()
	base := "http://" + ln.Addr().String()
	inner := f.seq.deps
	f.seq.deps = func(d managerDeps) managerDeps { d = inner(d); d.health = hs; return d }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.seq.start(ctx) }()
	defer func() { cancel(); <-done }()

	get := func(path string) (int, string) {
		resp, err := http.Get(base + path)
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatal(what)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitFor("healthz must name the set, the step and the error while it is retried", func() bool {
		_, body := get("/healthz")
		return strings.Contains(body, `"setup_failures":[{"scale_set":"gate","step":"register the scale set","last_error":`) &&
			strings.Contains(body, "503 Service Unavailable") && strings.Contains(body, `"status":"degraded"`)
	})
	if code, _ := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("readyz %d while the setup is retried, want 503", code)
	}
	f.gh.mu.Lock()
	f.gh.failEnsure = 0
	f.gh.mu.Unlock()
	waitFor("control: once the setup succeeds the set goes ready", func() bool {
		code, _ := get("/readyz")
		return code == http.StatusOK
	})
}

// runManager's own prepare (imagePrepare) and its start (startWithImages)
// pull an image only once the slot pool serves `state`. Control: a dry run
// pulls with no pool. (Opus r2 P3-2)
func TestTheRealPreparePullsAfterThePoolServes(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	var atPull []string
	var mu sync.Mutex
	pullers := imagePullers{
		docker: func(context.Context, config.ScaleSetConfig) error {
			mu.Lock()
			defer mu.Unlock()
			atPull = append(atPull, f.ask("state"))
			return nil
		},
		tart:   func(context.Context, config.ScaleSetConfig) error { t.Error("no Tart set here"); return nil },
		detect: func(context.Context, string, string) (provider.TartGuest, error) { return provider.TartGuestMacOS, nil },
	}
	rt := f.seq.runtimes[0]
	rt.config.RunnerImage = "ghcr.io/example/runner:latest"
	prepare := imagePrepare([]config.ScaleSetConfig{rt.config}, f.seq.runtimes, pullers, f.seq.logger)

	if err := startWithImages(context.Background(), true, f.seq, prepare); err != nil {
		t.Fatal(err)
	}
	if len(atPull) != 1 || !strings.HasPrefix(atPull[0], "no socket") {
		t.Fatalf("control: a dry run pulls with no pool: %q", atPull)
	}
	atPull = nil

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- startWithImages(ctx, false, f.seq, prepare) }()
	select {
	case <-f.gh.polled:
	case err := <-done:
		t.Fatalf("the start ended: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the set never polled")
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(atPull) != 1 || atPull[0] != "0 0 0 2" {
		t.Fatalf("state at the pull %q, want the pool serving (0 0 0 2)", atPull)
	}
}
