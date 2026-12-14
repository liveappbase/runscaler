package capacity

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

// Dispatch reads "a higher class waits" as TryAcquire and Advertised do:
// usable published demand counts, queued or not (a Mac set whose Acquire
// its own reconcile signal just cancelled still waits).
func TestDispatchYieldsToHigherDemandWithNoQueuedWaiter(t *testing.T) {
	for _, macDemand := range []int{1, 0} {
		b := NewBroker(1)
		mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return true }))
		linux := b.Register("linux", 0)
		hold := mustAcquire(t, linux)
		mac.SetDemand(macDemand)
		linuxWait := queue(t, b, linux)
		hold.Release()
		got := granted(linuxWait)
		if macDemand == 1 && got {
			t.Fatal("a freed slot went to a normal waiter while the Mac set has usable demand")
		}
		if macDemand == 0 && !got {
			t.Fatal("control: no Mac demand -> the normal waiter is served")
		}
	}
}

// Higher demand that cannot use a slot blocks nothing.
func TestDispatchIgnoresHigherDemandThatCannotUse(t *testing.T) {
	b := NewBroker(1)
	mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return false }))
	linux := b.Register("linux", 0)
	hold := mustAcquire(t, linux)
	mac.SetDemand(1)
	linuxWait := queue(t, b, linux)
	hold.Release()
	if !granted(linuxWait) {
		t.Fatal("Mac demand with no permit must not hold the slot back")
	}
}

// A minimum is reserved only for a set that can use a slot now: an unmet
// Mac minimum with both permits held does not keep Linux off the last slot.
func TestMinimumCountsOnlyForASetThatCanUse(t *testing.T) {
	for _, permit := range []bool{false, true} {
		var free atomic.Bool
		free.Store(permit)
		b := NewBroker(3)
		b.Register("mac", 1, WithClass(ClassHigh), WithCanUse(free.Load))
		linux := b.Register("linux", 0)
		h1, h2 := mustAcquire(t, linux), mustAcquire(t, linux)
		if got := linux.Advertised(2, 3); (got == 3) == permit {
			t.Fatalf("permit=%v: advertised %d", permit, got)
		}
		w := make(chan *Lease, 1)
		go func() {
			if l, err := linux.Acquire(context.Background()); err == nil {
				w <- l
			}
		}()
		got := granted(w)
		if !permit && !got {
			t.Fatal("both permits held: the Mac minimum cannot use the slot, Linux must get it")
		}
		if permit && got {
			t.Fatal("control: a free permit -> the slot stays reserved for the Mac minimum")
		}
		h1.Release()
		h2.Release()
	}
}

// Saturating math: no sum wraps before the clamp.
func TestAdvertisedSaturates(t *testing.T) {
	b := NewBroker(0) // unlimited: free = max
	a := b.Register("a", 0)
	if got := a.Advertised(math.MaxInt, math.MaxInt); got != math.MaxInt {
		t.Fatalf("own + free wrapped: %d", got)
	}
	if got := a.Advertised(5, 10); got != 10 {
		t.Fatalf("control: clamp to max: %d", got)
	}
	c := NewBroker(math.MaxInt)
	x := c.Register("x", 0)
	c.Register("y", math.MaxInt)
	c.Register("z", math.MaxInt)
	c.Register("w", math.MaxInt)
	if got := x.Advertised(1, 4); got > 1 {
		t.Fatalf("minimums reserve every slot: at most own (1), got %d (free wrapped)", got)
	}
}

// A slot held back for higher demand goes to the lower waiter as soon as
// that demand drops: a demand change re-runs dispatch.
func TestDemandDropServesTheHeldBackWaiter(t *testing.T) {
	b := NewBroker(1)
	mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return true }))
	linux := b.Register("linux", 0)
	hold := mustAcquire(t, linux)
	mac.SetDemand(1)
	linuxWait := queue(t, b, linux)
	hold.Release()
	if granted(linuxWait) {
		t.Fatal("control: held back while the Mac set waits")
	}
	mac.SetDemand(0)
	if !granted(linuxWait) {
		t.Fatal("the Mac demand dropped: the free slot must go to the Linux waiter")
	}
}

// A high set holds back the normal class only while it can take a slot now:
// in a start retry wait or cooldown it cannot, so a Linux waiter gets the
// free slot. dvitest still sees its demand. (Opus r2 P2-1 a, c)
func TestAHighSetInAStartWaitHoldsNothingBack(t *testing.T) {
	for _, waiting := range []bool{true, false} {
		b := NewBroker(1)
		c := &clock{t: time.Unix(1_000_000, 0)}
		b.SetClock(c.now)
		mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return true }))
		linux := b.Register("linux", 0)
		mac.SetDemand(1)
		if waiting {
			mac.SetStartWait(c.now().Add(time.Minute))
		}
		if l, busy := b.TryAcquire(); l != nil || busy != BusyCIWaiting {
			t.Fatalf("start wait %v: dvitest must still see the Mac demand: %v %q", waiting, l, busy)
		}
		w := make(chan *Lease, 1)
		go func() {
			if l, err := linux.Acquire(context.Background()); err == nil {
				w <- l
			}
		}()
		got := granted(w)
		if waiting && !got {
			t.Fatal("the Mac set waits to retry its start: the Linux waiter must get the free slot")
		}
		if !waiting && got {
			t.Fatal("control: a Mac set that can start now holds the slot back")
		}
		if waiting {
			c.advance(time.Minute)
			if got := linux.Advertised(1, 3); got != 1 {
				t.Fatalf("control: the wait is over, Mac demand holds the slot: Linux advertises %d, want own 1", got)
			}
		}
	}
}

// A high set holds back at most its demand: limit 3, Mac demand 1 -> Linux
// takes 2 and advertises own + 2; the 3rd waits. (Opus r2 P2-1 b)
func TestAHighSetHoldsBackOnlyItsDemand(t *testing.T) {
	b := NewBroker(3)
	mac := b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return true }))
	linux := b.Register("linux", 0)
	mac.SetDemand(1)
	if got := linux.Advertised(0, 4); got != 2 {
		t.Fatalf("Linux advertises %d, want the 2 slots the Mac demand leaves", got)
	}
	w := make(chan *Lease, 3)
	for range 3 {
		go func() {
			if l, err := linux.Acquire(context.Background()); err == nil {
				w <- l
			}
		}()
	}
	if !granted(w) || !granted(w) {
		t.Fatal("Mac demand 1 of limit 3: Linux must get 2 slots")
	}
	if granted(w) {
		t.Fatal("the 3rd slot is held back for the Mac demand")
	}
}
