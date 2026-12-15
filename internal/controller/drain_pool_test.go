package controller

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
)

// A5: a drain waits for the set's own CI jobs only. A dvitest slot held in
// the same broker does not keep it open.
func TestDrainWaitsForCIJobsNotForDVitest(t *testing.T) {
	for _, busyCI := range []bool{false, true} {
		b := capacity.NewBroker(2)
		ci := b.Register("ci", 0)
		dvt, busy := b.TryAcquire()
		if dvt == nil {
			t.Fatalf("dvitest slot: %s", busy)
		}
		p := &mockProvider{}
		s := NewScaleSetController(1, 0, 1, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(ci))
		if busyCI {
			if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
				t.Fatal(err)
			}
			waitFor(t, func() bool { return p.startedCount() == 1 }, "CI runner did not start")
			_ = s.HandleJobStarted(context.Background(), &scaleset.JobStarted{RunnerName: p.started[0]})
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		start := time.Now()
		err := s.Drain(ctx)
		cancel()
		waited := time.Since(start)
		if busyCI && err == nil {
			t.Fatal("control: a busy CI job must keep the drain open")
		}
		if !busyCI && (err != nil || waited > time.Second) {
			t.Fatalf("only a dvitest slot is held: drain must end at once, got %v after %v", err, waited)
		}
		if b.Snapshot().DVitestInUse != 1 {
			t.Fatal("a drain must not free a dvitest slot")
		}
		dvt.Release()
		s.Shutdown(context.Background())
	}
}
