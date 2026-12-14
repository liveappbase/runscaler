package capacity

import (
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

// pollOpen opens a poll that carries a capacity read now.
func pollOpen(a *Allocator) {
	_, read := a.AdvertisedFrom(zeroOwn, 1)
	a.PollOpen(read)
}

func holdBroker(limit int) (*Broker, *clock) {
	c := &clock{t: time.Unix(1_000_000, 0)}
	b := NewBroker(limit)
	b.SetClock(c.now)
	b.SetHold(20*time.Second, 120*time.Second)
	return b, c
}

// When a slot frees, dvitest waits hold-seconds so the CI sets can advertise
// it and GitHub can assign a job queued there.
func TestHoldAfterAFreedSlotRefusesDVitest(t *testing.T) {
	for _, kind := range []string{"ci", "dvitest"} {
		b, c := holdBroker(2)
		ci := b.Register("ci", 0)
		ci.SetDemand(0)
		var l *Lease
		if kind == "ci" {
			l = mustAcquire(t, ci)
		} else {
			l, _ = b.TryAcquire()
		}
		if s := b.Snapshot(); s.Waiters != 0 || !s.HoldUntil.IsZero() {
			t.Fatalf("control: no hold before a release: %+v", s)
		}
		l.Release()
		c.advance(time.Second)
		pollOpen(ci) // a healthy listener re-polls with the freed slot
		ci.PollOnWire(true)
		c.advance(18 * time.Second)
		if got, busy := b.TryAcquire(); got != nil || busy != BusyCIWaiting {
			t.Fatalf("%s lease freed 19 s ago: %v %q, want busy ci-waiting", kind, got, busy)
		}
		s := b.Snapshot()
		if s.Waiters < 1 || !s.HoldUntil.Equal(time.Unix(1_000_020, 0)) {
			t.Fatalf("inside the hold: %+v, want waiters >= 1 and the hold end", s)
		}
		c.advance(1 * time.Second)
		if s := b.Snapshot(); s.Waiters != 0 || !s.HoldUntil.IsZero() {
			t.Fatalf("control: after the hold, no demand: %+v", s)
		}
		if got, busy := b.TryAcquire(); got == nil {
			t.Fatalf("control: after the hold with no demand -> granted, got %q", busy)
		}
	}
}

// The hold binds dvitest only: a CI Acquire inside it is granted at once.
func TestHoldDoesNotDelayCI(t *testing.T) {
	b, _ := holdBroker(1)
	ci := b.Register("ci", 0)
	mustAcquire(t, ci).Release()
	if s := b.Snapshot(); s.HoldUntil.IsZero() {
		t.Fatal("control: the hold is on")
	}
	if l := mustAcquire(t, ci); l == nil {
		t.Fatal("CI inside the hold must be granted")
	}
}

func TestHoldZeroIsOff(t *testing.T) {
	b, _ := holdBroker(1)
	b.SetHold(0, 0)
	ci := b.Register("ci", 0)
	ci.SetDemand(0)
	mustAcquire(t, ci).Release()
	if l, busy := b.TryAcquire(); l == nil {
		t.Fatalf("hold 0 = off: %q", busy)
	}
}

// releaseHeld frees a slot at the start of a hold and returns a claim probe.
func releaseHeld(t *testing.T, b *Broker, ci *Allocator) func() bool {
	t.Helper()
	ci.SetDemand(0)
	mustAcquire(t, ci).Release()
	return func() bool {
		l, busy := b.TryAcquire()
		if l != nil {
			l.Release()
			return true
		}
		if busy != BusyCIWaiting {
			t.Fatalf("busy %q, want ci-waiting or granted", busy)
		}
		if b.Snapshot().Waiters < 1 {
			t.Fatal("state must report waiters >= 1 while the hold is on")
		}
		return false
	}
}

// A set whose listener is in a 60 s reconnect delay at the release has had
// no chance to advertise the slot: the hold lasts past hold-seconds until a
// poll it starts after the release is answered and applied (or at GitHub
// 5 s without an answer). Control: a healthy listener's hold ends at hold-seconds
// (TestHoldAfterAFreedSlotRefusesDVitest). (Codex r2 P1-2)
func TestHoldWaitsForAReconnectingSet(t *testing.T) {
	b, c := holdBroker(1)
	ci := b.Register("ci", 0)
	claim := releaseHeld(t, b, ci)
	c.advance(20 * time.Second)
	if claim() {
		t.Fatal("hold-seconds passed, but the set has not polled since the release: held")
	}
	c.advance(40 * time.Second)
	pollOpen(ci) // the reconnect's first poll
	c.advance(time.Second)
	if claim() {
		t.Fatal("its post-release poll is open 1 s and not answered: held")
	}
	ci.PollClosed(true)
	if !claim() {
		t.Fatal("its post-release poll was answered: the hold ends")
	}
}

// An open post-release poll counts once its request has been at GitHub 5 s
// without an answer (GitHub answers at once when it has a job for the set);
// a poll that fails counts not at all.
func TestHoldCountsAnOpenPollAndNotAFailedOne(t *testing.T) {
	b, c := holdBroker(1)
	ci := b.Register("ci", 0)
	claim := releaseHeld(t, b, ci)
	c.advance(time.Second)
	pollOpen(ci)
	ci.PollClosed(false) // 429
	c.advance(25 * time.Second)
	if claim() {
		t.Fatal("the post-release poll failed: the set had no chance, held")
	}
	pollOpen(ci)
	ci.PollOnWire(true)
	c.advance(4 * time.Second)
	if claim() {
		t.Fatal("open 4 s: held")
	}
	c.advance(time.Second)
	if !claim() {
		t.Fatal("open 5 s with no error: the hold ends")
	}
}

// A dead listener holds dvitest off for hold-max-seconds at most. Control:
// one second before the cap it is still held.
func TestHoldEndsAtTheCap(t *testing.T) {
	b, c := holdBroker(1)
	ci := b.Register("ci", 0)
	claim := releaseHeld(t, b, ci)
	c.advance(119 * time.Second)
	if claim() {
		t.Fatal("control: before the cap the dead listener holds")
	}
	if s := b.Snapshot(); !s.HoldUntil.Equal(time.Unix(1_000_120, 0)) {
		t.Fatalf("hold end %v, want the cap", s.HoldUntil)
	}
	c.advance(time.Second)
	if !claim() {
		t.Fatal("hold-max-seconds after the release the claim is granted")
	}
}

// Only a set that can use a slot is waited for.
func TestHoldDoesNotWaitForASetThatCannotUse(t *testing.T) {
	b, c := holdBroker(1)
	ci := b.Register("ci", 0)
	b.Register("mac", 0, WithClass(ClassHigh), WithCanUse(func() bool { return false }))
	claim := releaseHeld(t, b, ci)
	c.advance(time.Second)
	pollOpen(ci)
	ci.PollOnWire(true)
	c.advance(19 * time.Second)
	if !claim() {
		t.Fatal("a Mac set with no permit cannot use the slot: not waited for")
	}
}

// The 5 s credit counts only while the poll's request is at GitHub: not
// while it connects, and not in an SDK retry delay after a 503 or a 429.
// An answer counts only once the loop has applied it (PollClosed after
// Scale), however long Scale's acquire RPC takes. (Codex r3 P1, Opus r3
// P2-1)
func TestHoldCreditsAPollOnlyWhileItIsAtGitHub(t *testing.T) {
	b, c := holdBroker(1)
	ci := b.Register("ci", 0)
	claim := releaseHeld(t, b, ci)
	c.advance(time.Second)
	pollOpen(ci) // the poll starts; its request is not at GitHub yet
	c.advance(24 * time.Second)
	if claim() {
		t.Fatal("the poll's request never reached GitHub: held")
	}
	ci.PollOnWire(true)
	c.advance(4 * time.Second)
	if claim() {
		t.Fatal("at GitHub 4 s: held")
	}
	ci.PollOnWire(false) // a 503: the SDK waits before its retry
	c.advance(30 * time.Second)
	if claim() {
		t.Fatal("in the SDK's retry delay: held")
	}
	ci.PollOnWire(true)
	c.advance(5 * time.Second)
	if !claim() {
		t.Fatal("control: the retry is at GitHub 5 s: the hold ends")
	}
}

func TestHoldEndsOnlyOnceTheAnswerIsApplied(t *testing.T) {
	b, c := holdBroker(1)
	ci := b.Register("ci", 0)
	claim := releaseHeld(t, b, ci)
	c.advance(60 * time.Second) // the listener reconnects
	pollOpen(ci)
	ci.PollOnWire(true)
	c.advance(time.Second)
	ci.PollOnWire(false) // GitHub answers with a job at once
	c.advance(10 * time.Second)
	if claim() {
		t.Fatal("answered, but Scale has not returned (the acquire RPC): held")
	}
	ci.PollClosed(true) // Scale returned
	if !claim() {
		t.Fatal("control: the answer is applied: the hold ends")
	}
}

// An open poll whose capacity was read before the release earns no credit,
// however long its request is at GitHub, and a stale answer earns none
// either; a poll that carries a read after the release does. The hold cap
// ends it whatever. (Codex r7 P2-3)
func TestHoldCreditsOnlyAPollThatReadTheCapacityAfterTheRelease(t *testing.T) {
	for _, fresh := range []bool{false, true} {
		b, c := holdBroker(1)
		ci := b.Register("ci", 0)
		ci.SetDemand(0)
		l := mustAcquire(t, ci)
		_, read := ci.AdvertisedFrom(zeroOwn, 1)
		l.Release() // after the read, before the poll opens
		if fresh {
			_, read = ci.AdvertisedFrom(zeroOwn, 1)
		}
		ci.PollOpen(read)
		ci.PollOnWire(true)
		c.advance(25 * time.Second)
		l2, busy := b.TryAcquire()
		if fresh {
			if l2 == nil {
				t.Fatalf("control: a poll that read the freed slot, at GitHub 25 s: the hold ends, got %q", busy)
			}
			continue
		}
		if l2 != nil || busy != BusyCIWaiting {
			t.Fatalf("a poll that read the capacity before the release, at GitHub 25 s: %v %q, want busy ci-waiting", l2, busy)
		}
		ci.PollOnWire(false)
		ci.PollClosed(true)
		if l2, busy := b.TryAcquire(); l2 != nil || busy != BusyCIWaiting {
			t.Fatalf("that poll's answer, applied: %v %q, want busy ci-waiting", l2, busy)
		}
		c.advance(95 * time.Second)
		if l2, _ := b.TryAcquire(); l2 == nil {
			t.Fatal("control: the cap ends the hold")
		}
	}
}

// zeroOwn is a set with no runners of its own, for AdvertisedFrom.
func zeroOwn() int { return 0 }
