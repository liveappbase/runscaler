// Package capacity coordinates process-wide instance capacity.
package capacity

import (
	"context"
	"math"
	"sync"
	"time"
)

// Broker arbitrates runner capacity across all registered scale sets. Capacity
// needed to satisfy another scale set's minimum is reserved before surplus is
// handed out, and surplus waiters are served in FIFO order.
//
// A non-positive limit is unlimited.
type Broker struct {
	mu       sync.Mutex
	limit    int
	inUse    int
	groups   map[string]*group
	waiters  []*waiter
	dvitest  *group
	onChange []func()

	// hold: after a slot frees, dvitest waits at least this long, and until
	// every CI set that can use a slot has had a poll with it, so the sets
	// can advertise the slot and GitHub can assign a job queued there; at
	// most holdMax. 0 = off. released is the last release; releases counts
	// them, so a capacity read can tell whether it came after the latest.
	hold     time.Duration
	holdMax  time.Duration
	released time.Time
	releases uint64
	now      func() time.Time
}

type group struct {
	name       string
	minimum    int
	inUse      int
	class      Class
	canUse     func() bool
	demand     int
	demandRead bool
	queued     int
	// startWait: the set waits until then to retry a failed start.
	startWait time.Time
	// pollOpen is when this set's open poll started carrying what it
	// advertises now (zero: none open), and pollRead the release count its
	// capacity was read at; onWire is when that poll's current HTTP request
	// was written to GitHub (zero: not at GitHub now); answered and
	// answeredRead are pollOpen and pollRead of the last poll whose answer
	// was applied.
	pollOpen     time.Time
	pollRead     uint64
	onWire       time.Time
	answered     time.Time
	answeredRead uint64
}

type waiter struct {
	group     *group
	ready     chan struct{}
	lease     *Lease
	granted   bool
	cancelled bool
}

// Allocator is one scale set's view of a process-wide Broker.
type Allocator struct {
	broker *Broker
	group  *group
}

// NewBroker creates a process-wide capacity broker.
func NewBroker(limit int) *Broker {
	return &Broker{limit: limit, groups: make(map[string]*group), dvitest: &group{name: "dvitest", class: ClassDVitest}, now: time.Now}
}

// Register creates an allocator for a scale set. Callers must register every
// scale set before any of them starts acquiring capacity so all minimums are
// reserved from the beginning.
func (b *Broker) Register(name string, minimum int, opts ...GroupOption) *Allocator {
	if b == nil {
		return &Allocator{}
	}
	if minimum < 0 {
		minimum = 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.groups[name]; exists {
		panic("capacity: duplicate allocator name " + name)
	}
	g := &group{name: name, minimum: minimum, class: ClassNormal}
	for _, opt := range opts {
		opt(g)
	}
	b.groups[name] = g
	return &Allocator{broker: b, group: g}
}

// Acquire waits until this scale set may use one instance slot or ctx is
// cancelled. Requests below a scale set's minimum take priority over surplus.
func (a *Allocator) Acquire(ctx context.Context) (*Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a == nil || a.broker == nil || a.group == nil {
		return &Lease{}, nil
	}

	b := a.broker
	w := &waiter{group: a.group, ready: make(chan struct{})}
	b.mu.Lock()
	b.waiters = append(b.waiters, w)
	a.group.queued++
	b.dispatchLocked()
	if w.granted {
		lease := w.lease
		b.mu.Unlock()
		b.notify()
		return lease, nil
	}
	b.mu.Unlock()
	b.notify()

	select {
	case <-w.ready:
		b.notify()
		return w.lease, nil
	case <-ctx.Done():
		b.mu.Lock()
		if w.granted {
			lease := w.lease
			b.mu.Unlock()
			lease.Release()
			return nil, ctx.Err()
		}
		w.cancelled = true
		a.group.queued--
		b.dispatchLocked()
		b.mu.Unlock()
		b.notify()
		return nil, ctx.Err()
	}
}

// Limit returns the configured process-wide limit. A non-positive value means
// unlimited.
func (b *Broker) Limit() int {
	if b == nil {
		return 0
	}
	return b.limit
}

// SetLimit changes the process-wide limit (once the Tart guests are known)
// and serves any waiter the new limit admits.
func (b *Broker) SetLimit(limit int) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.limit = limit
	b.dispatchLocked()
	b.mu.Unlock()
	b.notify()
}

// InUse returns the number of currently leased instance slots.
func (b *Broker) InUse() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inUse
}

func (b *Broker) dispatchLocked() {
	for b.limit <= 0 || b.inUse < b.limit {
		idx := -1
		for _, class := range []Class{ClassHigh, ClassNormal} {
			// A higher set that can take a slot now holds back as many
			// slots as it wants, queued or not (its Acquire may be between
			// a cancel and a requeue), as Advertised does.
			held := b.heldBackLocked(class)
			if idx = b.nextWaiterLocked(class, true, held); idx < 0 {
				idx = b.nextWaiterLocked(class, false, held)
			}
			if idx >= 0 {
				break
			}
		}
		if idx < 0 {
			break
		}
		w := b.waiters[idx]
		b.waiters = append(b.waiters[:idx], b.waiters[idx+1:]...)
		b.inUse++
		w.group.inUse++
		w.group.queued--
		w.lease = &Lease{broker: b, group: w.group}
		w.granted = true
		close(w.ready)
	}
	b.compactWaitersLocked()
}

// nextWaiterLocked returns the first eligible waiter of class, after held
// slots stay back for higher classes. Minimum waiters are dispatched before
// surplus waiters; FIFO is preserved within each. A waiter that cannot use
// a slot now is passed over.
func (b *Broker) nextWaiterLocked(class Class, minimum bool, held int) int {
	for i, w := range b.waiters {
		if w.cancelled || w.group.class != class {
			continue
		}
		belowMinimum := w.group.inUse < w.group.minimum
		if belowMinimum != minimum || !w.group.usable() {
			continue
		}
		if belowMinimum && (b.limit <= 0 || satSub(satSub(b.limit, b.inUse), held) >= 1) {
			return i
		}
		if free, unlimited := b.freeLocked(w.group); !belowMinimum && (unlimited || satSub(free, held) >= 1) {
			return i
		}
	}
	return -1
}

// heldBackLocked is how many slots sets of a class above class hold back
// from it: each that can take a slot now (it can use one, and it is not
// waiting to retry a failed start, or it has a queued Acquire) holds its
// demand, beyond the unmet minimum freeLocked already reserves.
func (b *Broker) heldBackLocked(class Class) int {
	n := 0
	now := b.now()
	for _, g := range b.groups {
		if g.class <= class || !g.usable() || (g.queued == 0 && now.Before(g.startWait)) {
			continue
		}
		unmet := max(g.minimum-g.inUse, 0)
		n = satAdd(n, max(satSub(max(g.demand, g.queued), unmet), 0))
	}
	return n
}

func (g *group) usable() bool { return g.canUse == nil || g.canUse() }

// freeLocked is limit - in_use - the unmet minimums of other sets of the
// same or a higher class that can use a slot now. Saturating: it never wraps.
func (b *Broker) freeLocked(requesting *group) (free int, unlimited bool) {
	if b.limit <= 0 {
		return 0, true
	}
	free = satSub(b.limit, b.inUse)
	for _, g := range b.groups {
		if g == requesting || g.inUse >= g.minimum || g.class < requesting.class || !g.usable() {
			continue
		}
		free = satSub(free, g.minimum-g.inUse)
	}
	return free, false
}

// satAdd and satSub clamp to the int range instead of wrapping.
func satAdd(a, b int) int {
	s := a + b
	switch {
	case a > 0 && b > 0 && s < 0:
		return math.MaxInt
	case a < 0 && b < 0 && s >= 0:
		return math.MinInt
	}
	return s
}

func satSub(a, b int) int {
	if b == math.MinInt {
		return satAdd(satAdd(a, math.MaxInt), 1)
	}
	return satAdd(a, -b)
}

func (b *Broker) surplusAvailableLocked(requesting *group) bool {
	free, unlimited := b.freeLocked(requesting)
	return unlimited || free >= 1
}

func (b *Broker) compactWaitersLocked() {
	kept := b.waiters[:0]
	for _, w := range b.waiters {
		if !w.cancelled {
			kept = append(kept, w)
		}
	}
	b.waiters = kept
}

// Lease owns one Broker slot. Release is idempotent so lifecycle cleanup can
// safely converge from job-complete, crash, drain, and shutdown paths.
type Lease struct {
	broker *Broker
	group  *group
	once   sync.Once
}

// Release returns the slot to the broker.
func (l *Lease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		if l.broker == nil || l.group == nil {
			return
		}
		b := l.broker
		b.mu.Lock()
		b.inUse--
		l.group.inUse--
		b.releases++
		if b.hold > 0 {
			b.released = b.now()
		}
		b.dispatchLocked()
		b.mu.Unlock()
		b.notify()
	})
}
