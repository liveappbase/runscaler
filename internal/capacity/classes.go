package capacity

import "time"

// Class orders who gets a freed slot: high (macOS on the Studio) before
// normal CI before dvitest. dvitest never queues.
type Class int

const (
	ClassDVitest Class = iota
	ClassNormal
	ClassHigh
)

// Busy is why TryAcquire refused a slot.
type Busy string

const (
	BusyFull      Busy = "full"
	BusyCIWaiting Busy = "ci-waiting"
)

// GroupOption configures a registered scale set.
type GroupOption func(*group)

// WithClass sets the set's priority class (default normal).
func WithClass(c Class) GroupOption { return func(g *group) { g.class = c } }

// WithCanUse tells the broker whether the set could use a slot right now
// (macOS: a free host permit). The broker only reads it.
func WithCanUse(f func() bool) GroupOption { return func(g *group) { g.canUse = f } }

// Snapshot is the pool's state as the socket and healthz report it.
type Snapshot struct {
	InUse, Waiters, DVitestInUse, Limit int
	// HoldUntil is the end of the dvitest hold; zero when none is on.
	HoldUntil time.Time
}

// SetHold sets how long dvitest waits after a slot frees (0 = off), and the
// most it waits for a CI set that has not polled since.
func (b *Broker) SetHold(d, most time.Duration) {
	b.mu.Lock()
	b.hold = max(d, 0)
	b.holdMax = max(most, b.hold)
	b.mu.Unlock()
}

// pollAnswerGrace: an open poll that carries the freed slot counts once its
// request has been at GitHub this long with no answer. GitHub answers a poll
// at once when it has a job for the set; an empty poll is held about 50 s.
const pollAnswerGrace = 5 * time.Second

// PollOpen tells the broker this set has a poll open that carries the value
// AdvertisedFrom returned with read: a new poll, or an open one whose value
// did not change at a newer read. Only a poll whose value was read after the
// latest release earns hold credit: one read before it carries the old
// capacity, however late it opens.
func (a *Allocator) PollOpen(read uint64) {
	if a == nil || a.broker == nil || a.group == nil {
		return
	}
	b := a.broker
	b.mu.Lock()
	if g := a.group; g.pollOpen.IsZero() || read > g.pollRead {
		g.pollOpen, g.pollRead = b.now(), read
	}
	b.mu.Unlock()
}

// PollOnWire tells the broker whether the open poll's HTTP request is at
// GitHub now: written to the connection and not yet answered. It is not
// while the request connects, once an answer or an error has come back, and
// in an SDK retry delay.
func (a *Allocator) PollOnWire(open bool) {
	if a == nil || a.broker == nil || a.group == nil {
		return
	}
	b := a.broker
	b.mu.Lock()
	if open {
		a.group.onWire = b.now()
	} else {
		a.group.onWire = time.Time{}
	}
	b.mu.Unlock()
}

// PollClosed tells the broker this set's open poll ended: answered and its
// answer applied (ok: Scale returned), or failed. A re-poll's own cancel is
// neither.
func (a *Allocator) PollClosed(ok bool) {
	if a == nil || a.broker == nil || a.group == nil {
		return
	}
	b := a.broker
	b.mu.Lock()
	if g := a.group; ok && !g.pollOpen.IsZero() {
		g.answered, g.answeredRead = g.pollOpen, g.pollRead
	}
	a.group.pollOpen = time.Time{}
	a.group.onWire = time.Time{}
	b.mu.Unlock()
}

// holdingLocked: a slot freed less than hold ago, or less than holdMax ago
// while a CI set that can use a slot has not had a poll with it.
func (b *Broker) holdingLocked() bool {
	if b.hold <= 0 || b.released.IsZero() {
		return false
	}
	now := b.now()
	switch {
	case !now.Before(b.released.Add(b.holdMax)):
		return false
	case now.Before(b.released.Add(b.hold)):
		return true
	}
	for _, g := range b.groups {
		if g.usable() && !g.polledSince(b.releases, now) {
			return true
		}
	}
	return false
}

// polledSince: a poll whose capacity was read after the latest release
// (releases) was answered and its answer applied, or its request has been
// at GitHub pollAnswerGrace (counted from the later of the poll's start and
// the request's write) with no answer yet.
func (g *group) polledSince(releases uint64, now time.Time) bool {
	if !g.answered.IsZero() && g.answeredRead == releases {
		return true
	}
	if g.pollOpen.IsZero() || g.pollRead != releases || g.onWire.IsZero() {
		return false
	}
	return !now.Before(later(g.pollOpen, g.onWire).Add(pollAnswerGrace))
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// holdEndLocked is the hold's end as healthz reports it: hold-seconds after
// the release, or the cap while a set has not polled.
func (b *Broker) holdEndLocked() time.Time {
	if end := b.released.Add(b.hold); b.now().Before(end) {
		return end
	}
	return b.released.Add(b.holdMax)
}

// SetClock replaces the broker's clock (tests).
func (b *Broker) SetClock(now func() time.Time) {
	b.mu.Lock()
	b.now = now
	b.mu.Unlock()
}

// SetDemand records how many runners this set wants and has no slot for
// ("a CI job waits for this host") from a desired count read from GitHub;
// it marks the set's first demand read.
func (a *Allocator) SetDemand(n int) { a.setDemand(n, true) }

// UpdateDemand records the same value between desired counts (a lease
// handoff, a reconcile pass); it does not mark the first read.
func (a *Allocator) UpdateDemand(n int) { a.setDemand(n, false) }

func (a *Allocator) setDemand(n int, read bool) {
	if a == nil || a.broker == nil || a.group == nil {
		return
	}
	b := a.broker
	b.mu.Lock()
	changed := a.group.demand != max(n, 0) || (read && !a.group.demandRead)
	a.group.demand = max(n, 0)
	a.group.demandRead = a.group.demandRead || read
	if changed {
		b.dispatchLocked() // a slot held back for this demand may be free now
	}
	b.mu.Unlock()
	if changed {
		b.notify()
	}
}

// SetStartWait records until when this set waits to retry a failed start
// (zero: no wait).
func (a *Allocator) SetStartWait(until time.Time) {
	if a == nil || a.broker == nil || a.group == nil {
		return
	}
	b := a.broker
	b.mu.Lock()
	changed := !a.group.startWait.Equal(until)
	a.group.startWait = until
	if changed {
		b.dispatchLocked() // a slot held back for this set may be free now
	}
	b.mu.Unlock()
	if changed {
		b.notify()
	}
}

// Advertised is what the set tells GitHub: clamp[0,max](own + free), where
// free leaves out the slots higher classes hold back (heldBackLocked).
func (a *Allocator) Advertised(own, maxRunners int) int {
	n, _ := a.AdvertisedFrom(func() int { return own }, maxRunners)
	return n
}

// AdvertisedFrom is Advertised and read, the release count it was read at,
// for PollOpen, with own read by the call (the set's runners now, under their
// own lock). It is the only exported way to get read, so a poll cannot pass
// an own read before the count. read is the release count from BEFORE
// own is read: a slot freed while own and the pool are read (with a runner
// recorded meanwhile, own is one short) leaves the poll with an older count,
// so it earns no hold credit for a release its value may not carry.
func (a *Allocator) AdvertisedFrom(ownInUse func() int, maxRunners int) (n int, read uint64) {
	if a == nil || a.broker == nil || a.group == nil {
		return maxRunners, 0
	}
	b := a.broker
	b.mu.Lock()
	read = b.releases
	b.mu.Unlock()
	own := ownInUse()
	b.mu.Lock()
	free, unlimited := b.freeLocked(a.group)
	if unlimited {
		free = maxRunners
	}
	if !unlimited {
		free = max(satSub(free, b.heldBackLocked(a.group.class)), 0)
	}
	b.mu.Unlock()
	return min(max(satAdd(own, free), 0), maxRunners), read
}

func (g *group) waiting() bool { return g.demand > 0 || g.queued > 0 }

// higherWaitsLocked reports a CI set of a class above class that waits and
// can use a slot now.
func (b *Broker) higherWaitsLocked(class Class) bool {
	for _, g := range b.groups {
		if g.class > class && g.waiting() && g.usable() {
			return true
		}
	}
	return false
}

// TryAcquire takes a dvitest slot now or says why not; it never queues.
func (b *Broker) TryAcquire() (*Lease, Busy) {
	b.mu.Lock()
	if !b.surplusAvailableLocked(b.dvitest) {
		b.mu.Unlock()
		return nil, BusyFull
	}
	if b.higherWaitsLocked(ClassDVitest) || b.holdingLocked() {
		b.mu.Unlock()
		return nil, BusyCIWaiting
	}
	l := b.takeLocked()
	b.mu.Unlock()
	b.notify()
	return l, ""
}

// Reserve counts a dvitest slot found at start, whatever the limit.
func (b *Broker) Reserve() *Lease {
	b.mu.Lock()
	l := b.takeLocked()
	b.mu.Unlock()
	b.notify()
	return l
}

func (b *Broker) takeLocked() *Lease {
	b.inUse++
	b.dvitest.inUse++
	return &Lease{broker: b, group: b.dvitest}
}

// Kick re-runs dispatch after something outside the broker changed, such as
// a macOS permit's return.
func (b *Broker) Kick() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.dispatchLocked()
	b.mu.Unlock()
	b.notify()
}

// Snapshot reads the pool.
func (b *Broker) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := Snapshot{InUse: b.inUse, DVitestInUse: b.dvitest.inUse, Limit: b.limit}
	for _, g := range b.groups {
		s.Waiters += max(g.demand, g.queued)
	}
	// Whatever makes a claim busy ci-waiting shows as a waiter in `state`.
	if b.holdingLocked() {
		s.Waiters = max(s.Waiters, 1)
		s.HoldUntil = b.holdEndLocked()
	}
	return s
}

// AllDemandRead reports whether every CI set has had its first demand read.
func (b *Broker) AllDemandRead() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, g := range b.groups {
		if !g.demandRead {
			return false
		}
	}
	return true
}

// OnChange registers f to run (outside the lock) after any change that can
// move a set's advertised value.
func (b *Broker) OnChange(f func()) {
	b.mu.Lock()
	b.onChange = append(b.onChange, f)
	b.mu.Unlock()
}

func (b *Broker) notify() {
	b.mu.Lock()
	fs := b.onChange
	b.mu.Unlock()
	for _, f := range fs {
		f()
	}
}
