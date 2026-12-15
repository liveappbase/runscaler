package controller

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
)

// The pool's "a CI job waits" is the controller's demand: what it wants and
// has no slot for, set at every demand read and every reconcile it can scale.
func TestControllerPublishesDemand(t *testing.T) {
	b := capacity.NewBroker(1)
	a := b.Register("ci", 0)
	p := &mockProvider{}
	s := NewScaleSetController(1, 0, 2, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
	defer s.Shutdown(context.Background())
	if b.AllDemandRead() {
		t.Fatal("no demand read yet")
	}
	held := b.Reserve()
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if !b.AllDemandRead() {
		t.Fatal("the first demand read must be marked")
	}
	waitFor(t, func() bool { return b.Snapshot().Waiters == 1 }, "a CI job with no slot must count as waiting")
	held.Release()
	waitFor(t, func() bool { return p.startedCount() == 1 }, "runner did not start")
	waitFor(t, func() bool { return b.Snapshot().Waiters == 0 }, "demand must drop once the job has a slot")
}

func TestControllerKeepsDemandWhileItCannotScale(t *testing.T) {
	for _, completed := range []bool{true, false} {
		b := capacity.NewBroker(2)
		a := b.Register("ci", 0)
		p := &mockProvider{}
		s := NewScaleSetController(1, 0, 3, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
		if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { return p.startedCount() == 1 }, "runner did not start")
		held := b.Reserve()
		if _, err := s.HandleDesiredRunnerCount(context.Background(), 2); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { return b.Snapshot().Waiters == 1 }, "second job must wait")
		if completed {
			name := p.started[0]
			if err := s.HandleJobCompleted(context.Background(), &scaleset.JobCompleted{RunnerName: name}); err != nil {
				t.Fatal(err)
			}
			waitFor(t, func() bool { return p.removedCount() == 1 }, "runner not removed")
		}
		held.Release()
		if completed {
			// The control's controller takes the freed slot inside the
			// release, so only here does in_use fall.
			waitFor(t, func() bool { return b.Snapshot().InUse <= 1 }, "slots not freed")
			if l, busy := b.TryAcquire(); l != nil || busy != capacity.BusyCIWaiting {
				t.Fatalf("demand must keep its last value while the controller cannot scale: %v %q", l, busy)
			}
			if w := b.Snapshot().Waiters; w != 1 {
				t.Fatalf("the last value (1) is kept, not recomputed from a stale desired count: waiters %d", w)
			}
		} else {
			// Control: the controller can scale, so it takes the freed slot
			// for the waiting job and its demand is met.
			waitFor(t, func() bool { return p.startedCount() == 2 && b.Snapshot().Waiters == 0 }, "control: the second job must get the slot and leave demand")
			if l, busy := b.TryAcquire(); l != nil || busy != capacity.BusyFull {
				t.Fatalf("control: both slots are CI's: %v %q", l, busy)
			}
		}
		s.Shutdown(context.Background())
	}
}

func TestOwnInUseCountsProvisioningIdleBusy(t *testing.T) {
	p := &blockingCleanupProvider{removeStarted: make(chan string, 2), release: make(chan struct{})}
	s := NewScaleSetController(1, 0, 3, p, &mockScaleset{}, slog.New(slog.DiscardHandler))
	defer s.Shutdown(context.Background())
	defer close(p.release)
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return s.OwnInUse() == 2 }, "two runners must count")
	var name string
	s.instances.mu.Lock()
	for n := range s.instances.instances {
		name = n
		break
	}
	s.instances.mu.Unlock()
	if err := s.HandleJobCompleted(context.Background(), &scaleset.JobCompleted{RunnerName: name}); err != nil {
		t.Fatal(err)
	}
	<-p.removeStarted
	if _, _, _, removing := s.InstanceLifecycleCounts(); removing != 1 {
		t.Fatalf("removing %d, want 1", removing)
	}
	if got := s.OwnInUse(); got != 1 {
		t.Fatalf("a runner in removal must not count as own in use: %d", got)
	}
}

// A runner going into removal lowers what the set advertises with no lease
// change, so the controller tells the poll loop itself.
func TestStateChangeHookFiresOnCompletion(t *testing.T) {
	var fired atomic.Int32
	p := &mockProvider{}
	s := NewScaleSetController(1, 0, 2, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithStateChange(func() { fired.Add(1) }))
	defer s.Shutdown(context.Background())
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return p.startedCount() == 1 }, "runner did not start")
	before := fired.Load()
	if err := s.HandleJobCompleted(context.Background(), &scaleset.JobCompleted{RunnerName: p.started[0]}); err != nil {
		t.Fatal(err)
	}
	if fired.Load() <= before {
		t.Fatal("job completion must signal a state change")
	}
}

// A completion is one demand step: a demand published between the runner
// leaving the count and the completion blocking scale-up must not see the
// set as able to scale with one runner fewer (waiters 2, not the kept 1).
// The hook publishes from another goroutine in that window. Control: the
// same cell with no completion keeps waiters 1 (TestControllerKeepsDemand-
// WhileItCannotScale). Flaked ~2 % before the fix (seen at 565ee9f).
func TestACompletionIsOneDemandStep(t *testing.T) {
	b := capacity.NewBroker(2)
	a := b.Register("ci", 0)
	p := &mockProvider{}
	s := NewScaleSetController(1, 0, 3, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
	defer s.Shutdown(context.Background())
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return p.startedCount() == 1 }, "runner did not start")
	held := b.Reserve()
	defer held.Release()
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return b.Snapshot().Waiters == 1 }, "second job must wait")
	s.afterMarkDone = func() {
		done := make(chan struct{})
		go func() { s.publishDemand(false); close(done) }()
		select {
		case <-done:
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := s.HandleJobCompleted(context.Background(), &scaleset.JobCompleted{RunnerName: p.started[0]}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if w := b.Snapshot().Waiters; w != 1 {
		t.Fatalf("a demand published inside the completion: waiters %d, want the kept 1", w)
	}
}
