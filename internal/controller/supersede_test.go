package controller

// Pins how jobs this set acquired count as demand between statistics: a
// newer message's statistics replace the acquisitions they count in one
// broker-visible update, with no gap through that message's own acquire
// RPC (Codex r2 P1-3); acquisitions are bounded with the target before the
// runners are subtracted (Codex r2 P2-2); an acquisition no statistics,
// start or completion ever confirms leaves demand after 10 min (Opus r2
// P3-1).

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/metrics"
)

// holdStarts keeps the controller from taking a slot, so what the broker
// sees is the published demand alone: its reconciler is stopped (a start
// retry wait alone does not hold: the reconciler clears it whenever the
// target is met, and then starts a runner at the next higher target), and
// the retry wait stays set, as a set that waits to retry a start publishes.
func holdStarts(s *ScaleSetController) {
	s.cancelWork()
	s.workerWG.Wait()
	s.runtimeMu.Lock()
	s.runtime.NextRetryAt = time.Now().Add(time.Hour)
	s.runtimeMu.Unlock()
}

func jobs(ids ...int64) []*scaleset.JobAvailable {
	var out []*scaleset.JobAvailable
	for _, id := range ids {
		out = append(out, &scaleset.JobAvailable{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: id}})
	}
	return out
}

// Message A acquires job 1 (its statistics predate it); message B's
// statistics count job 1 and B offers job 2. Through B, job 1 is demand
// without a gap: the broker's waiters never drop below job 1 and job 2
// (in flight from before B's RPC), a claim during B's RPC is busy
// ci-waiting, and after it both count. Control: nothing assigned or
// acquired -> only job 2 waits during the RPC.
func TestNewerStatisticsReplaceAcquisitionsInOneUpdate(t *testing.T) {
	for _, assigned := range []bool{true, false} {
		b := capacity.NewBroker(1)
		a := b.Register("ci", 0)
		s := NewScaleSetController(1, 0, 4, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
		holdStarts(s)
		var during any
		acq := &fakeAcquirer{}
		h := NewMessageHandler(acq, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
		n := 0
		if assigned {
			if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0), JobAvailableMessages: jobs(1)}); err != nil {
				t.Fatal(err)
			}
			n = 1
		}
		var seen atomic.Int64
		seen.Store(100)
		b.OnChange(func() {
			if w := int64(b.Snapshot().Waiters); w < seen.Load() {
				seen.Store(w)
			}
		})
		waitersDuring := -1
		acq.before = func() {
			waitersDuring = b.Snapshot().Waiters
			l, busy := b.TryAcquire()
			if l != nil {
				busy = "granted"
				l.Release()
			}
			during = busy
		}
		if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 2, Statistics: stats(n), JobAvailableMessages: jobs(2)}); err != nil {
			t.Fatal(err)
		}
		if waitersDuring != n+1 {
			t.Fatalf("assigned=%v: waiters during B's acquire RPC %d, want %d (job 1 counted once, job 2 in flight)", assigned, waitersDuring, n+1)
		}
		if during != capacity.BusyCIWaiting {
			t.Fatalf("assigned=%v: a claim during B's acquire RPC got %v, want busy ci-waiting", assigned, during)
		}
		// The control's first notification (the start wait) precedes job 2.
		if got := seen.Load(); assigned && got < int64(n+1) {
			t.Fatalf("assigned=%v: waiters dropped to %d during B, want never below %d: the replacement is one update", assigned, got, n+1)
		}
		if got := b.Snapshot().Waiters; got != n+1 {
			t.Fatalf("after B: waiters %d, want the assigned job and job 2 (%d)", got, n+1)
		}
		s.Shutdown(context.Background())
	}
}

// An acquired job is bounded by the target with the assigned jobs, before
// the runners are subtracted: a set at its max with an idle runner has no
// deficit for it. Control: a set with room and no runner has one.
func TestAcquiredJobsAreBoundedByTheTarget(t *testing.T) {
	t.Run("spare idle runner", func(t *testing.T) {
		b := capacity.NewBroker(3)
		a := b.Register("mac", 1)
		p := &mockProvider{}
		s := NewScaleSetController(1, 1, 1, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
		defer s.Shutdown(context.Background())
		h := NewMessageHandler(&fakeAcquirer{}, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
		if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0)}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { return p.startedCount() == 1 && s.OwnInUse() == 1 }, "the minimum runner did not start")
		if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 2, JobAvailableMessages: jobs(7)}); err != nil {
			t.Fatal(err)
		}
		if got := b.Snapshot().Waiters; got != 0 {
			t.Fatalf("min = max = 1 with an idle runner: the acquired job needs no slot, waiters %d", got)
		}
	})
	t.Run("genuine deficit", func(t *testing.T) {
		b := capacity.NewBroker(3)
		a := b.Register("ci", 0)
		s := NewScaleSetController(1, 0, 2, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a))
		defer s.Shutdown(context.Background())
		holdStarts(s)
		h := NewMessageHandler(&fakeAcquirer{}, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
		if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0), JobAvailableMessages: jobs(7)}); err != nil {
			t.Fatal(err)
		}
		if got := b.Snapshot().Waiters; got != 1 {
			t.Fatalf("control: no runner, room for one: waiters %d, want 1", got)
		}
	})
}

// An acquisition no message ever confirms leaves demand after 10 minutes,
// logged and counted. Control: inside the bound it still counts.
func TestAnUnconfirmedAcquisitionExpires(t *testing.T) {
	b := capacity.NewBroker(1)
	a := b.Register("ci", 0)
	var offset atomic.Int64
	start := time.Now()
	clock := func() time.Time { return start.Add(time.Duration(offset.Load())) }
	s := NewScaleSetController(1, 0, 2, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(a), withClock(clock))
	defer s.Shutdown(context.Background())
	holdStarts(s)
	h := NewMessageHandler(&fakeAcquirer{}, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
	if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0), JobAvailableMessages: jobs(7)}); err != nil {
		t.Fatal(err)
	}
	offset.Store(int64(10*time.Minute - time.Second))
	if err := h.Scale(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if got := b.Snapshot().Waiters; got != 1 {
		t.Fatalf("control: inside 10 min the acquired job still waits: %d", got)
	}
	offset.Store(int64(10*time.Minute + time.Second))
	if err := h.Scale(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if got := b.Snapshot().Waiters; got != 0 {
		t.Fatalf("an acquisition unconfirmed for 10 min must leave demand: waiters %d", got)
	}
	if got := s.RuntimeStatus().ExpiredAcquisitions; got != 1 {
		t.Fatalf("healthz must count the expired acquisition: %d", got)
	}
}
