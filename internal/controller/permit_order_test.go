package controller

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
)

// permitProvider models one macOS permit: a VM takes it at start and gives
// it back inside RemoveInstance.
type permitProvider struct {
	mu      sync.Mutex
	free    atomic.Bool
	started []string
	kick    func()
}

func (p *permitProvider) StartInstance(_ context.Context, name, _ string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.free.Store(false)
	p.started = append(p.started, name)
	return "vm-" + name, nil
}

func (p *permitProvider) RemoveInstance(context.Context, string) error {
	p.free.Store(true)
	p.kick()
	return nil
}

func (p *permitProvider) Shutdown(context.Context) {}

func TestMacPermitReturnsBeforeItsLease(t *testing.T) {
	for _, macWaits := range []bool{true, false} {
		b := capacity.NewBroker(1)
		p := &permitProvider{kick: b.Kick}
		p.free.Store(true)
		mac := b.Register("mac", 0, capacity.WithClass(capacity.ClassHigh), capacity.WithCanUse(p.free.Load))
		linux := b.Register("linux", 0)
		s := NewScaleSetController(1, 0, 1, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(mac))
		if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { p.mu.Lock(); defer p.mu.Unlock(); return len(p.started) == 1 }, "Mac job did not start")
		got := make(chan string, 2)
		waitAcquire := func(a *capacity.Allocator, who string) {
			go func() {
				if l, err := a.Acquire(context.Background()); err == nil {
					got <- who
					l.Release()
				}
			}()
		}
		waitAcquire(linux, "linux")
		waitFor(t, func() bool { return b.Snapshot().Waiters >= 1 }, "Linux waiter not queued")
		if macWaits {
			waitAcquire(mac, "mac")
			time.Sleep(20 * time.Millisecond)
		}
		p.mu.Lock()
		name := p.started[0]
		p.mu.Unlock()
		if err := s.HandleJobCompleted(context.Background(), &scaleset.JobCompleted{RunnerName: name}); err != nil {
			t.Fatal(err)
		}
		want := "linux"
		if macWaits {
			want = "mac"
		}
		select {
		case who := <-got:
			if who != want {
				t.Fatalf("Mac waiting=%v: the freed slot went to %s, want %s (the permit must return before the lease)", macWaits, who, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no waiter served")
		}
		s.Shutdown(context.Background())
	}
}
