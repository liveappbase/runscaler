package capacity

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func mustAcquire(t *testing.T, a *Allocator) *Lease {
	t.Helper()
	l, err := a.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// queue starts a blocking Acquire and waits until the broker holds its waiter.
func queue(t *testing.T, b *Broker, a *Allocator) <-chan *Lease {
	t.Helper()
	b.mu.Lock()
	before := len(b.waiters)
	b.mu.Unlock()
	got := make(chan *Lease, 1)
	go func() {
		l, err := a.Acquire(context.Background())
		if err == nil {
			got <- l
		}
	}()
	waitForWaiters(t, b, before+1)
	return got
}

func granted(c <-chan *Lease) bool {
	select {
	case <-c:
		return true
	case <-time.After(50 * time.Millisecond):
		return false
	}
}

func TestTryAcquireYieldsToCIDemand(t *testing.T) {
	b := NewBroker(2)
	ci := b.Register("ci", 0)
	ci.SetDemand(1)
	if l, busy := b.TryAcquire(); l != nil || busy != BusyCIWaiting {
		t.Fatalf("demand pending: got %v %q, want busy ci-waiting", l, busy)
	}
	ci.SetDemand(0)
	l, busy := b.TryAcquire()
	if l == nil || busy != "" {
		t.Fatalf("control: no demand -> granted, got %q", busy)
	}
	if s := b.Snapshot(); s.InUse != 1 || s.DVitestInUse != 1 || s.Limit != 2 {
		t.Fatalf("snapshot %+v", s)
	}
	l.Release()
	if s := b.Snapshot(); s.InUse != 0 || s.DVitestInUse != 0 {
		t.Fatalf("after release %+v", s)
	}
}

func TestTryAcquireSeesAQueuedWaiterWithoutDemand(t *testing.T) {
	b := NewBroker(1)
	ci := b.Register("ci", 0)
	hold := mustAcquire(t, ci)
	waiting := queue(t, b, ci)
	hold.Release()
	if !granted(waiting) {
		t.Fatal("the freed slot must go to the queued CI waiter")
	}
	if l, busy := b.TryAcquire(); l != nil || busy != BusyFull {
		t.Fatalf("freed slot raced to dvitest: %v %q", l, busy)
	}
}

func TestTryAcquireHasNoCapAndSaysFull(t *testing.T) {
	b := NewBroker(3)
	b.Register("ci", 0)
	for i := range 3 {
		if l, busy := b.TryAcquire(); l == nil {
			t.Fatalf("dvitest slot %d refused (%q); dvitest has no cap", i, busy)
		}
	}
	if l, busy := b.TryAcquire(); l != nil || busy != BusyFull {
		t.Fatalf("all busy: got %v %q, want full", l, busy)
	}
}

func TestTryAcquireLeavesOtherSetsMinimum(t *testing.T) {
	b := NewBroker(1)
	b.Register("ci", 1)
	if l, busy := b.TryAcquire(); l != nil || busy != BusyFull {
		t.Fatalf("dvitest took a CI set's reserved minimum: %q", busy)
	}
}

func TestReserveCountsBeyondTheLimit(t *testing.T) {
	b := NewBroker(1)
	ci := b.Register("ci", 0)
	r1, r2 := b.Reserve(), b.Reserve()
	if s := b.Snapshot(); s.InUse != 2 || s.DVitestInUse != 2 {
		t.Fatalf("reservations %+v", s)
	}
	waiting := queue(t, b, ci)
	r1.Release()
	if granted(waiting) {
		t.Fatal("still over the limit after one release")
	}
	r2.Release()
	if !granted(waiting) {
		t.Fatal("CI not served once reservations freed")
	}
}

func TestSnapshotWaitersCountsDemand(t *testing.T) {
	b := NewBroker(4)
	b.Register("a", 0).SetDemand(2)
	b.Register("b", 0).SetDemand(1)
	if s := b.Snapshot(); s.Waiters != 3 {
		t.Fatalf("waiters %d, want 3", s.Waiters)
	}
}

func TestAllDemandReadNeedsEverySet(t *testing.T) {
	b := NewBroker(4)
	a, c := b.Register("a", 0), b.Register("b", 0)
	if b.AllDemandRead() {
		t.Fatal("no set read yet")
	}
	a.SetDemand(0)
	if b.AllDemandRead() {
		t.Fatal("one set left")
	}
	c.SetDemand(0)
	if !b.AllDemandRead() {
		t.Fatal("every set read")
	}
}

func TestHighClassGetsTheFreedSlot(t *testing.T) {
	for _, withMac := range []bool{true, false} {
		b := NewBroker(1)
		mac := b.Register("mac", 0, WithClass(ClassHigh))
		linux := b.Register("linux", 0)
		hold := mustAcquire(t, linux)
		linuxWait := queue(t, b, linux)
		var macWait <-chan *Lease
		if withMac {
			macWait = queue(t, b, mac)
		}
		hold.Release()
		if withMac {
			if !granted(macWait) || granted(linuxWait) {
				t.Fatal("the Mac waiter must get the freed slot")
			}
		} else if !granted(linuxWait) {
			t.Fatal("control: no Mac waiter -> Linux")
		}
	}
}

func TestHighWaiterThatCannotUseIsPassedOver(t *testing.T) {
	for _, permitFree := range []bool{false, true} {
		var free atomic.Bool
		free.Store(permitFree)
		b := NewBroker(1)
		mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(free.Load))
		linux := b.Register("linux", 0)
		hold := mustAcquire(t, linux)
		macWait := queue(t, b, mac)
		linuxWait := queue(t, b, linux)
		hold.Release()
		if permitFree {
			if !granted(macWait) || granted(linuxWait) {
				t.Fatal("control: a free permit -> Mac")
			}
		} else if !granted(linuxWait) || granted(macWait) {
			t.Fatal("both permits held -> the slot goes to Linux")
		}
	}
}

func TestPermitReturnKicksTheBroker(t *testing.T) {
	var free atomic.Bool
	b := NewBroker(1)
	mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(free.Load))
	macWait := queue(t, b, mac)
	if granted(macWait) {
		t.Fatal("granted with no permit")
	}
	free.Store(true)
	b.Kick()
	if !granted(macWait) {
		t.Fatal("a permit's return must kick the broker")
	}
}

func TestTwoMacWaitersOnOnePermitBothGranted(t *testing.T) {
	b := NewBroker(2)
	mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return true }))
	linux := b.Register("linux", 0)
	h1, h2 := mustAcquire(t, linux), mustAcquire(t, linux)
	w1, w2 := queue(t, b, mac), queue(t, b, mac)
	h1.Release()
	h2.Release()
	if !granted(w1) || !granted(w2) {
		t.Fatal("the broker takes no permit: both Mac waiters get a slot")
	}
}

func TestDVitestYieldsToAMacWaiterThatCanUse(t *testing.T) {
	for _, canUse := range []bool{true, false} {
		b := NewBroker(2)
		mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return canUse }))
		mac.SetDemand(1)
		l, busy := b.TryAcquire()
		if canUse && busy != BusyCIWaiting {
			t.Fatalf("Mac waiter that can use: got %q", busy)
		}
		if !canUse && l == nil {
			t.Fatalf("control: a Mac waiter that cannot use blocks nothing, got %q", busy)
		}
	}
}

func TestHighClassBeatsALowerSetsMinimum(t *testing.T) {
	b := NewBroker(1)
	mac := b.Register("mac", 0, WithClass(ClassHigh))
	linux := b.Register("linux", 1)
	hold := b.Reserve()
	linuxWait := queue(t, b, linux)
	macWait := queue(t, b, mac)
	hold.Release()
	if !granted(macWait) || granted(linuxWait) {
		t.Fatal("high beats a normal set below its minimum")
	}

	b = NewBroker(1)
	surplus := b.Register("surplus", 0)
	minimum := b.Register("minimum", 1)
	hold = b.Reserve()
	sw := queue(t, b, surplus)
	mw := queue(t, b, minimum)
	hold.Release()
	if !granted(mw) || granted(sw) {
		t.Fatal("control: same class -> minimum first")
	}
}

func TestAdvertised(t *testing.T) {
	b := NewBroker(4)
	a := b.Register("a", 0)
	c := b.Register("c", 1)
	l := mustAcquire(t, a)
	if got := a.Advertised(1, 4); got != 3 {
		t.Fatalf("own 1 + free 2 (one reserved for c's minimum) = %d, want 3", got)
	}
	if got := a.Advertised(1, 2); got != 2 {
		t.Fatalf("clamp to max: %d", got)
	}
	d := b.Reserve()
	e := b.Reserve()
	f := mustAcquire(t, c)
	if got := a.Advertised(1, 4); got != 1 {
		t.Fatalf("full: advertise own in use, got %d", got)
	}
	if got := a.Advertised(0, 4); got != 0 {
		t.Fatalf("clamp at 0: %d", got)
	}
	for _, x := range []*Lease{l, d, e, f} {
		x.Release()
	}
}

// A Mac set that can use a slot and wants every free slot leaves a normal
// set only its own in use (Opus r2 P2-1: it holds back its demand, no
// more; TestAHighSetHoldsBackOnlyItsDemand).
func TestNormalAdvertisesOwnWhileAMacWaiterCanUse(t *testing.T) {
	for _, macWaits := range []bool{true, false} {
		b := NewBroker(3)
		mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return true }))
		linux := b.Register("linux", 0)
		hold := mustAcquire(t, linux)
		if macWaits {
			mac.SetDemand(2)
		}
		got := linux.Advertised(1, 3)
		if macWaits && got != 1 {
			t.Fatalf("Mac demand takes both free slots: normal advertises own (1), got %d", got)
		}
		if !macWaits && got != 3 {
			t.Fatalf("control: own + free = 3, got %d", got)
		}
		hold.Release()
	}
}

func TestRunningJobKeepsItsLeaseWhenMacWaits(t *testing.T) {
	b := NewBroker(1)
	mac := b.Register("mac", 0, WithClass(ClassHigh))
	linux := b.Register("linux", 0)
	hold := mustAcquire(t, linux)
	macWait := queue(t, b, mac)
	if granted(macWait) || b.InUse() != 1 {
		t.Fatal("a running job is never stopped for a higher class")
	}
	hold.Release()
	if !granted(macWait) {
		t.Fatal("Mac not served after the job ended")
	}
}

func TestOnChangeFiresOnLeaseAndDemand(t *testing.T) {
	b := NewBroker(2)
	a := b.Register("a", 0)
	var n atomic.Int32
	b.OnChange(func() { n.Add(1) })
	step := func(what string, want int32, f func()) {
		t.Helper()
		before := n.Load()
		f()
		if got := n.Load() - before; got != want {
			t.Fatalf("%s: %d change notifications, want %d", what, got, want)
		}
	}
	var l *Lease
	step("a CI lease", 1, func() { l = mustAcquire(t, a) })
	step("its release", 1, func() { l.Release() })
	step("a demand change", 1, func() { a.SetDemand(1) })
	step("the same demand again", 0, func() { a.SetDemand(1) })
	var d *Lease
	step("a refused dvitest claim", 0, func() { d, _ = b.TryAcquire() })
	if d != nil {
		t.Fatal("control: CI demand with a free slot keeps it from dvitest")
	}
	step("demand gone", 1, func() { a.SetDemand(0) })
	step("a dvitest grant", 1, func() { d, _ = b.TryAcquire() })
	step("its release", 1, func() { d.Release() })
}
