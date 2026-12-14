package main

// Pins that every drain, by SIGTERM or by a dead slot pool socket, takes no
// new work (Codex r4 P2-3): the set's next poll advertises 0, an offered
// job is not acquired, and a completion in the same message as an offer is
// applied, so the busy runner is removed once its job is done and not
// before.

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

func TestADrainTakesNoNewWork(t *testing.T) {
	for _, how := range []string{"socket", "sigterm"} {
		t.Run(how, func(t *testing.T) {
			f := newSeqFixture(t, 3, 3)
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
			var running atomic.Bool
			f.gh.jobRunning = running.Load
			f.gh.messages = make(chan *scaleset.RunnerScaleSetMessage, 4)
			applied := make(chan struct{}, 4)
			f.gh.onDelete = func() { applied <- struct{}{} }
			var mu sync.Mutex
			var acquires int
			f.gh.onAcquire = func() { mu.Lock(); acquires++; mu.Unlock() }
			acquired := func() int { mu.Lock(); defer mu.Unlock(); return acquires }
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
			waitApplied := func(what string) {
				t.Helper()
				select {
				case <-applied:
				case <-time.After(5 * time.Second):
					t.Fatalf("%s was not applied", what)
				}
			}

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
				JobAvailableMessages: []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 8}}},
				Statistics:           &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: 1, TotalBusyRunners: 1}}
			waitApplied("the first message")
			waitApplied("the job start")
			if got := acquired(); got != 1 {
				t.Fatalf("control: before the drain an offered job is acquired, AcquireJobs calls %d", got)
			}
			before := -1
			for len(f.gh.polled) > 0 {
				before = <-f.gh.polled
			}
			if before <= 0 {
				t.Fatalf("control: before the drain the set advertises its spare slots, got %d", before)
			}

			bad := errors.New("accept: cannot allocate memory")
			if how == "socket" {
				fail <- bad
			} else {
				drain.request()
			}
			last := before // the open poll's value, until a poll after the drain
			deadline := time.After(5 * time.Second)
			for last != 0 {
				select {
				case last = <-f.gh.polled:
				case <-deadline:
					t.Fatalf("the draining set's polls advertise %d, want 0: a drain takes no new work", last)
				}
			}

			f.gh.messages <- &scaleset.RunnerScaleSetMessage{MessageID: 3, JobAvailableMessages: []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 9}}},
				Statistics: &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: 2, TotalBusyRunners: 1}}
			waitApplied("the offer during the drain")
			if got := acquired(); got != 1 {
				t.Fatalf("a draining set called AcquireJobs (%d calls, want the 1 before the drain)", got)
			}
			if r := p.removals(); len(r) != 0 {
				t.Fatalf("removed %q while its job ran", r)
			}
			running.Store(false)
			f.gh.messages <- &scaleset.RunnerScaleSetMessage{MessageID: 4, JobCompletedMessages: []*scaleset.JobCompleted{{Result: "succeeded", RunnerID: 1, RunnerName: name, JobMessageBase: job}},
				JobAvailableMessages: []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 10}}},
				Statistics:           &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: 2}}
			select {
			case err := <-done:
				if how == "socket" && !errors.Is(err, bad) {
					t.Fatalf("the start returned %v, want the socket's error", err)
				}
				if how == "sigterm" && err != nil {
					t.Fatalf("a drain by signal returns %v, want nil", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the drain did not end: the completion in a message with an offer must be applied")
			}
			if got := acquired(); got != 1 {
				t.Fatalf("a draining set called AcquireJobs (%d calls, want 1)", got)
			}
			if r := p.removals(); len(r) != 1 {
				t.Fatalf("removals %q, want the runner once, after its job", r)
			}
		})
	}
}
