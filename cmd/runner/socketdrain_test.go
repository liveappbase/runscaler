package main

// Pins what a dead slot pool socket does to running CI (Codex r3 P2-2, Opus
// r3 P3-1): it stops the runner through the graceful drain, as SIGTERM
// does: the listener keeps delivering JobCompleted, a busy runner is removed
// only once its job completed, and the start still returns the socket's
// error (a non-zero exit).

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/provider"
	"github.com/ysya/runscaler/internal/slots"
)

// fakeProvider starts runners that do nothing and records removals.
type fakeProvider struct {
	mu      sync.Mutex
	started chan string
	removed []string
}

func (p *fakeProvider) StartInstance(_ context.Context, name, _ string) (string, error) {
	p.started <- name
	return "i-" + name, nil
}

func (p *fakeProvider) RemoveInstance(_ context.Context, id string) error {
	p.mu.Lock()
	p.removed = append(p.removed, id)
	p.mu.Unlock()
	return nil
}

func (p *fakeProvider) Shutdown(context.Context) {}

func (p *fakeProvider) removals() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.removed...)
}

func TestADeadSocketDrainsABusyRunner(t *testing.T) {
	for _, how := range []string{"socket", "sigterm"} { // sigterm: the control, the same drain by signal
		t.Run(how, func(t *testing.T) {
			f := newSeqFixture(t, 2, 2)
			fail := make(chan error, 1)
			f.seq.slots.listen = func(path string) (slots.Acceptor, error) {
				ln, err := slots.Listen(path)
				if err != nil {
					return nil, err
				}
				return &failingAcceptor{UnixListener: ln, fail: fail}, nil
			}
			drain := newDrainSignal()
			f.seq.drain = drain
			p := &fakeProvider{started: make(chan string, 4)}
			f.gh.jit = true
			var running atomic.Bool // GitHub's view: the runner holds a job
			f.gh.jobRunning = running.Load
			f.gh.messages = make(chan *scaleset.RunnerScaleSetMessage, 4)
			applied := make(chan struct{}, 4) // Scale returned for a message
			f.gh.onDelete = func() { applied <- struct{}{} }
			f.seq.services = func(*capacity.Broker, *poolHealth) (managerDeps, func(), error) {
				return managerDeps{drainTimeout: time.Minute}, func() {}, nil
			}
			deps := f.seq.deps
			f.seq.deps = func(d managerDeps) managerDeps {
				d = deps(d)
				d.newProvider = func(*scaleSetRuntime) provider.InstanceProvider { return p }
				return d
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- f.seq.start(ctx) }()

			f.gh.messages <- &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: 1}}
			var name string
			select {
			case name = <-p.started:
			case <-time.After(5 * time.Second):
				t.Fatal("no runner started")
			}
			job := scaleset.JobMessageBase{RunnerRequestID: 7}
			running.Store(true)
			f.gh.messages <- &scaleset.RunnerScaleSetMessage{MessageID: 2, JobStartedMessages: []*scaleset.JobStarted{{RunnerID: 1, RunnerName: name, JobMessageBase: job}},
				Statistics: &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: 1, TotalBusyRunners: 1}}
			for range 2 {
				select {
				case <-applied:
				case <-time.After(5 * time.Second):
					t.Fatal("the job start was not applied")
				}
			}

			bad := errors.New("accept: cannot allocate memory")
			if how == "socket" {
				fail <- bad
			} else {
				drain.request()
			}
			time.Sleep(1500 * time.Millisecond) // the drain's own pass (1 s)
			select {
			case err := <-done:
				t.Fatalf("the start ended (%v) while a runner was busy: its job must finish first", err)
			default:
			}
			if r := p.removals(); len(r) != 0 {
				t.Fatalf("removed %q while its job ran: a dead socket must drain, not force-remove", r)
			}
			running.Store(false)
			f.gh.messages <- &scaleset.RunnerScaleSetMessage{MessageID: 3, JobCompletedMessages: []*scaleset.JobCompleted{{Result: "succeeded", RunnerID: 1, RunnerName: name, JobMessageBase: job}},
				Statistics: &scaleset.RunnerScaleSetStatistic{}}
			select {
			case err := <-done:
				if how == "socket" && !errors.Is(err, bad) {
					t.Fatalf("the start returned %v, want the socket's error", err)
				}
				if how == "sigterm" && err != nil {
					t.Fatalf("control: a drain by signal returns %v, want nil", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the drain did not end once the job completed: the listener must deliver JobCompleted")
			}
			if r := p.removals(); len(r) != 1 {
				t.Fatalf("removals %q, want the runner once, after its job", r)
			}
		})
	}
}
