package controller

// Pins that a set waiting to retry a failed start tells the pool, so a high
// set in its start backoff or cooldown holds no slot back from the normal
// class (Opus r2 P2-1).

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ysya/runscaler/internal/capacity"
)

func TestAFailedHighStartLetsTheNormalWaiterIn(t *testing.T) {
	for _, fails := range []bool{true, false} {
		b := capacity.NewBroker(1)
		mac := b.Register("mac", 0, capacity.WithClass(capacity.ClassHigh))
		linux := b.Register("linux", 0)
		starting, proceed := make(chan struct{}), make(chan struct{})
		p := &gatedStartProvider{fail: fails, starting: starting, proceed: proceed}
		s := NewScaleSetController(1, 0, 1, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(mac))
		if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		<-starting // the Mac set holds the only slot
		got := make(chan *capacity.Lease, 1)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			if l, err := linux.Acquire(ctx); err == nil {
				got <- l
			}
		}()
		waitFor(t, func() bool { return b.Snapshot().Waiters == 1 }, "the Linux waiter did not queue")
		close(proceed)
		var granted bool
		select {
		case l := <-got:
			granted = true
			l.Release()
		case <-time.After(time.Second):
		}
		cancel()
		s.Shutdown(context.Background())
		if fails && !granted {
			t.Fatal("the Mac start failed and waits to retry: the Linux waiter must get the slot")
		}
		if !fails && granted {
			t.Fatal("control: a Mac runner holds the slot")
		}
	}
}

// gatedStartProvider holds its first start until proceed, then fails it or
// lets it run.
type gatedStartProvider struct {
	mockProvider
	fail              bool
	starting, proceed chan struct{}
	once              bool
}

func (p *gatedStartProvider) StartInstance(ctx context.Context, name, jit string) (string, error) {
	if !p.once {
		p.once = true
		close(p.starting)
		<-p.proceed
	}
	if p.fail {
		return "", errStartFailed
	}
	return p.mockProvider.StartInstance(ctx, name, jit)
}

var errStartFailed = errorString("start failed")

type errorString string

func (e errorString) Error() string { return string(e) }

// A high set's runner that exits before it is ready puts the set in its
// start wait at once: a slot freed while that runner's removal still runs
// is not held back from the normal class. Without the publish, the wait
// reached the pool only at the removal's end. (Opus r3 P3-2)
func TestAnExitBeforeReadyPublishesTheStartWait(t *testing.T) {
	b := capacity.NewBroker(3)
	mac := b.Register("mac", 0, capacity.WithClass(capacity.ClassHigh))
	linux := b.Register("linux", 0)
	held, err := linux.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p := &exitingProvider{waits: map[string]chan struct{}{}, removing: make(chan string, 4), release: make(chan struct{})}
	s := NewScaleSetController(1, 0, 3, p, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(mac))
	defer func() { close(p.release); s.Shutdown(context.Background()) }()
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 3); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return p.startedCount() == 2 }, "the Mac set did not start two runners")
	waitFor(t, func() bool { return linux.Advertised(0, 3) == 0 }, "control: the Mac set's demand holds the last slot")
	p.exit(1) // the second runner exits before it is ready
	select {
	case <-p.removing: // its removal runs (and blocks): the worker is past its Acquire
	case <-time.After(2 * time.Second):
		t.Fatal("no removal of the exited runner")
	}
	held.Release() // a slot frees while the removal runs
	if got := linux.Advertised(0, 3); got != 1 {
		t.Fatalf("Linux advertises %d, want the freed slot: the Mac set waits to retry its start", got)
	}
}

// exitingProvider's runners run until exit; a removal blocks until release.
type exitingProvider struct {
	mu       sync.Mutex
	started  []string
	waits    map[string]chan struct{}
	removing chan string
	release  chan struct{}
}

func (p *exitingProvider) StartInstance(_ context.Context, name, _ string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := "instance-" + name
	p.started = append(p.started, id)
	p.waits[id] = make(chan struct{})
	return id, nil
}

func (p *exitingProvider) WaitInstance(ctx context.Context, id string) error {
	p.mu.Lock()
	w := p.waits[id]
	p.mu.Unlock()
	select {
	case <-w:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *exitingProvider) RemoveInstance(ctx context.Context, id string) error {
	select {
	case p.removing <- id:
	default:
	}
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *exitingProvider) Shutdown(context.Context) {}

func (p *exitingProvider) startedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.started)
}

func (p *exitingProvider) exit(i int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	close(p.waits[p.started[i]])
}
