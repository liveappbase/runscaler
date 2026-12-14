package controller

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/metrics"
)

// A job this set acquired counts as "a CI job waits" at once: the
// statistics of the same message predate the acquire, so they must not
// clear it, and neither must an idle poll's re-applied statistics. A later
// message's statistics take over. (Opus r1 P2-1)
func TestAcquiredJobCountsAsDemandUntilLaterStatistics(t *testing.T) {
	for _, acquire := range []bool{true, false} {
		b := capacity.NewBroker(1)
		a := b.Register("ci", 0)
		p := &mockProvider{}
		s := NewScaleSetController(1, 0, 2, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
		h := NewMessageHandler(&fakeAcquirer{}, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
		msg := &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0)}
		if acquire {
			msg.JobAvailableMessages = []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 7}}}
		}
		if err := h.Scale(context.Background(), msg); err != nil {
			t.Fatal(err)
		}
		l, busy := b.TryAcquire()
		if !acquire {
			if l == nil {
				t.Fatalf("control: no acquire -> granted, got %q", busy)
			}
			l.Release()
			s.Shutdown(context.Background())
			continue
		}
		if l != nil || busy != capacity.BusyCIWaiting {
			t.Fatalf("an acquired job whose statistics do not count it yet: %v %q, want busy ci-waiting", l, busy)
		}
		if err := h.Scale(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		if l, busy := b.TryAcquire(); l != nil || busy != capacity.BusyCIWaiting {
			t.Fatalf("an idle poll re-applies old statistics; it must not clear the acquired job: %q", busy)
		}
		if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 2, Statistics: stats(0)}); err != nil {
			t.Fatal(err)
		}
		if l, busy := b.TryAcquire(); l == nil {
			t.Fatalf("a later message's statistics (the job no longer assigned) take over: %q", busy)
		} else {
			l.Release()
		}
		s.Shutdown(context.Background())
	}
}

// A JobStarted for the acquired request ends its count: a runner has it.
func TestAcquiredJobEndsAtItsJobStarted(t *testing.T) {
	b := capacity.NewBroker(1)
	a := b.Register("ci", 0)
	s := NewScaleSetController(1, 0, 2, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
	defer s.Shutdown(context.Background())
	h := NewMessageHandler(&fakeAcquirer{}, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
	if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0),
		JobAvailableMessages: []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 7}}}}); err != nil {
		t.Fatal(err)
	}
	if b.Snapshot().Waiters != 1 {
		t.Fatalf("control: the acquired job waits: %+v", b.Snapshot())
	}
	if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 2,
		JobStartedMessages: []*scaleset.JobStarted{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 7}, RunnerName: "elsewhere"}}}); err != nil {
		t.Fatal(err)
	}
	if b.Snapshot().Waiters != 0 {
		t.Fatalf("its JobStarted must end the count: %+v", b.Snapshot())
	}
}

// releaseProbe tries one dvitest claim at the moment a lease is released
// (inside the broker's change notification, before the controller goes on).
type releaseProbe struct {
	armed atomic.Bool
	busy  atomic.Value
}

func probeRelease(b *capacity.Broker) *releaseProbe {
	r := &releaseProbe{}
	b.OnChange(func() {
		if !r.armed.Load() || b.InUse() != 0 {
			return
		}
		l, busy := b.TryAcquire()
		if busy == capacity.BusyFull {
			return // CI took the slot after the read: no claim saw it
		}
		if !r.armed.CompareAndSwap(true, false) {
			if l != nil {
				l.Release()
			}
			return
		}
		if l != nil {
			busy = "granted"
		}
		r.busy.Store(busy)
	})
	return r
}

// A removal's lease reaches dvitest only after demand is recomputed: an
// idle runner in removal still counts, so a job assigned during the removal
// shows no deficit until the runner is gone. (Codex r1 P1-3)
//
// A reconcile pass that runs between the runner's removal and its release
// queues for the slot and takes it inside the release, so no claim can see
// it: CI got the slot, which is the rule, but the run proves nothing about
// the order. Such a run is tried again; one run must see the release.
func TestRemovalReleaseSeesTheRecomputedDemand(t *testing.T) {
	for _, assigned := range []int{1, 0} {
		var got any
		for try := 0; try < 20 && got == nil; try++ {
			got = removalReleaseClaim(t, assigned)
		}
		if got == nil {
			t.Fatalf("assigned %d: 20 runs and no claim saw the release", assigned)
		}
		want := capacity.BusyCIWaiting
		if assigned == 0 {
			want = "granted"
		}
		if got != want {
			t.Fatalf("assigned %d: a claim at the removal's release got %v, want %v", assigned, got, want)
		}
	}
}

// removalReleaseClaim returns what a claim at the removal's release got, or
// nil when CI took the slot inside the release.
func removalReleaseClaim(t *testing.T, assigned int) any {
	t.Helper()
	b := capacity.NewBroker(1)
	a := b.Register("ci", 0)
	p := &blockingCleanupProvider{removeStarted: make(chan string, 1), release: make(chan struct{})}
	s := NewScaleSetController(1, 0, 2, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
	defer s.Shutdown(context.Background())
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return b.InUse() == 1 && s.OwnInUse() == 1 }, "runner did not start")
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	<-p.removeStarted
	if _, err := s.HandleDesiredRunnerCount(context.Background(), assigned); err != nil {
		t.Fatal(err)
	}
	probe := probeRelease(b)
	probe.armed.Store(true)
	close(p.release)
	// Settled: a claim saw the release, or a new runner holds the slot.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := probe.busy.Load(); got != nil {
			return got
		}
		if _, _, _, removing := s.InstanceLifecycleCounts(); removing == 0 && s.OwnInUse() == 1 && probe.busy.Load() == nil {
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("no release seen: in use %d, %+v", b.InUse(), b.Snapshot())
	return probe.busy.Load()
}

type failingStartProvider struct {
	mockProvider
	starting func()
}

func (p *failingStartProvider) StartInstance(context.Context, string, string) (string, error) {
	p.starting()
	return "", errors.New("start failed")
}

// A failed start gives its lease back only after demand counts the job
// again.
func TestFailedStartReleaseSeesTheDemand(t *testing.T) {
	b := capacity.NewBroker(1)
	a := b.Register("ci", 0)
	probe := probeRelease(b)
	p := &failingStartProvider{starting: func() { probe.armed.Store(true) }} // the lease is held now
	s := NewScaleSetController(1, 0, 2, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
	defer s.Shutdown(context.Background())
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return probe.busy.Load() != nil }, "no release seen")
	if got := probe.busy.Load(); got != capacity.BusyCIWaiting {
		t.Fatalf("a claim at a failed start's release got %v, want busy ci-waiting", got)
	}
}

// Demand drops as soon as the lease is taken and the runner is reserved,
// not after its slow start. (Opus r1 P3-3)
func TestDemandDropsWhenTheRunnerIsReserved(t *testing.T) {
	b := capacity.NewBroker(2)
	a := b.Register("ci", 0)
	p := &blockingProvider{started: make(chan string, 1), release: make(chan struct{})}
	s := NewScaleSetController(1, 0, 2, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
	defer s.Shutdown(context.Background())
	defer close(p.release)
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	<-p.started
	if got := b.Snapshot().Waiters; got != 0 {
		t.Fatalf("the job has a slot and a provisioning runner: waiters %d, want 0", got)
	}
}

// The first demand read is the first desired count, not a reconcile pass.
// (Opus r1 P3-2)
func TestReconcileDoesNotMarkTheFirstDemandRead(t *testing.T) {
	b := capacity.NewBroker(1)
	a := b.Register("ci", 1)
	held := b.Reserve()
	defer held.Release()
	s := NewScaleSetController(1, 1, 2, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
	defer s.Shutdown(context.Background())
	s.signalReconcile()
	waitFor(t, func() bool { return b.Snapshot().Waiters == 1 }, "the reconcile pass did not publish the minimum's demand")
	if b.AllDemandRead() {
		t.Fatal("a reconcile pass marked the first demand read")
	}
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if !b.AllDemandRead() {
		t.Fatal("control: the first desired count marks it")
	}
}
