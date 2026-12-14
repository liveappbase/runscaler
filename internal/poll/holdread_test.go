package poll

// Pins that only a poll that carries the capacity read after the latest
// release earns the slot pool's hold credit (Codex r7 P2-3): a slot that
// frees between the loop's capacity read and the poll's open leaves that
// poll carrying the old capacity, so its answer, applied, does not end the
// hold. The next poll, which carries the new capacity, does once answered;
// with no such answer the 120 s cap still ends it. Control: a release
// before the read lets the first poll's answer end the hold.

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
)

type holdClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *holdClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *holdClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func holdClaim(b *capacity.Broker) string {
	l, busy := b.TryAcquire()
	if l != nil {
		l.Release()
		return "granted"
	}
	return string(busy)
}

func TestAPollThatReadTheOldCapacityEarnsNoHoldCredit(t *testing.T) {
	for _, tc := range []struct {
		name string
		// releaseAfterRead: the slot frees between the first capacity read
		// and the poll's open; otherwise just before the read.
		releaseAfterRead bool
		end              string // how the hold ends: "answer" (the next poll's), "cap"
	}{
		{"released after the read, the next poll's answer ends it", true, "answer"},
		{"released after the read, the cap ends it", true, "cap"},
		{"control: released before the read", false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := &holdClock{t: time.Unix(1_000_000, 0)}
			b := capacity.NewBroker(1)
			b.SetClock(clk.now)
			b.SetHold(20*time.Second, 120*time.Second)
			ci := b.Register("ci", 0)
			ci.SetDemand(0)
			lease := b.Reserve() // the pool is full: a dvitest lease
			var once sync.Once
			advertised := func() (int, uint64) {
				if !tc.releaseAfterRead {
					once.Do(lease.Release)
				}
				v, read := ci.AdvertisedFrom(zeroOwn, 1)
				once.Do(lease.Release)
				return v, read
			}
			sess := newFakeSession()
			l := &Loop{Client: sess, Scaler: &fakeScaler{}, Advertised: advertised, Watch: ci, Logger: slog.New(slog.DiscardHandler)}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- l.Run(ctx) }()
			t.Cleanup(func() { cancel(); <-done })

			eventually(t, time.Second, func() bool { return len(sess.capacities()) == 1 }, "no poll")
			sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: &scaleset.RunnerScaleSetStatistic{}})
			eventually(t, time.Second, func() bool { return len(sess.capacities()) == 2 }, "no second poll")
			want := []int{0, 1}
			if !tc.releaseAfterRead {
				want = []int{1, 1}
			}
			if got := sess.capacities(); !slices.Equal(got, want) {
				t.Fatalf("the polls carried %v, want %v", got, want)
			}
			clk.advance(19 * time.Second)
			if got := holdClaim(b); got != string(capacity.BusyCIWaiting) {
				t.Fatalf("control: inside hold-seconds a claim got %q, want ci-waiting", got)
			}
			clk.advance(time.Second)
			got := holdClaim(b)
			if !tc.releaseAfterRead {
				if got != "granted" {
					t.Fatalf("control: the first poll carried the freed slot and was answered: a claim at hold-seconds got %q, want granted", got)
				}
				return
			}
			if got != string(capacity.BusyCIWaiting) {
				t.Fatalf("at hold-seconds a claim got %q, want ci-waiting: the answered poll carried the capacity read before the release", got)
			}
			switch tc.end {
			case "answer":
				sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 2, Statistics: &scaleset.RunnerScaleSetStatistic{}})
				eventually(t, time.Second, func() bool { return len(sess.capacities()) == 3 }, "no third poll")
				if got := holdClaim(b); got != "granted" {
					t.Fatalf("the poll that carried the new capacity was answered: a claim got %q, want granted", got)
				}
			case "cap":
				clk.advance(99 * time.Second)
				if got := holdClaim(b); got != string(capacity.BusyCIWaiting) {
					t.Fatalf("control: 1 s before the cap a claim got %q, want ci-waiting", got)
				}
				clk.advance(time.Second)
				if got := holdClaim(b); got != "granted" {
					t.Fatalf("at the 120 s cap a claim got %q, want granted", got)
				}
			}
		})
	}
}

// readSpy forwards to the allocator and records each read PollOpen hears.
type readSpy struct {
	*capacity.Allocator
	mu    sync.Mutex
	reads []uint64
}

func (w *readSpy) PollOpen(read uint64) {
	w.mu.Lock()
	w.reads = append(w.reads, read)
	w.mu.Unlock()
	w.Allocator.PollOpen(read)
}

func (w *readSpy) count() int { w.mu.Lock(); defer w.mu.Unlock(); return len(w.reads) }

// A release while a poll is open that leaves its value unchanged re-affirms
// that poll with the new read, so its answer ends the hold. Control: a claim
// inside hold-seconds is busy.
func TestARePollAffirmedAfterAReleaseEarnsHoldCredit(t *testing.T) {
	clk := &holdClock{t: time.Unix(1_000_000, 0)}
	b := capacity.NewBroker(2)
	b.SetClock(clk.now)
	b.SetHold(20*time.Second, 120*time.Second)
	ci := b.Register("ci", 0)
	ci.SetDemand(0)
	lease := b.Reserve() // one of two slots: the set still advertises its max, 1
	changes := make(chan struct{}, 1)
	b.OnChange(func() {
		select {
		case changes <- struct{}{}:
		default:
		}
	})
	sess := newFakeSession()
	spy := &readSpy{Allocator: ci}
	l := &Loop{Client: sess, Scaler: &fakeScaler{}, Advertised: func() (int, uint64) { return ci.AdvertisedFrom(zeroOwn, 1) },
		Changes: changes, Coalesce: 20 * time.Millisecond, Watch: spy, Logger: slog.New(slog.DiscardHandler)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	eventually(t, time.Second, func() bool { return len(sess.capacities()) == 1 }, "no poll")
	lease.Release()
	eventually(t, time.Second, func() bool { return spy.count() == 2 }, "the open poll was not re-affirmed after the release")
	sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: &scaleset.RunnerScaleSetStatistic{}})
	eventually(t, time.Second, func() bool { return len(sess.capacities()) == 2 }, "no second poll")
	if got := sess.capacities(); !slices.Equal(got, []int{1, 1}) {
		t.Fatalf("the polls carried %v, want [1 1]: no re-poll, the value did not change", got)
	}
	clk.advance(19 * time.Second)
	if got := holdClaim(b); got != string(capacity.BusyCIWaiting) {
		t.Fatalf("control: inside hold-seconds a claim got %q, want ci-waiting", got)
	}
	clk.advance(time.Second)
	if got := holdClaim(b); got != "granted" {
		t.Fatalf("the re-affirmed poll carried the read after the release and was answered: a claim got %q, want granted", got)
	}
}

// deleteGate holds each DeleteMessage until gate closes.
type deleteGate struct {
	*fakeSession
	gate    chan struct{}
	entered chan struct{}
}

func (d *deleteGate) DeleteMessage(ctx context.Context, id int) error {
	select {
	case d.entered <- struct{}{}:
	default:
	}
	<-d.gate
	return d.fakeSession.DeleteMessage(ctx, id)
}

// Pins that the value a poll carries and its release count come from one
// consistent read (Codex r8 P2): the set's second runner is recorded and a
// dvitest slot frees between the read of its own runners and the pool's
// read. The poll carries 2 (1 runner + 1 free) where the set can take 3;
// such a poll, answered and applied with its DELETE pending, must earn no
// hold credit: claims stay ci-waiting past hold-seconds, and the next poll
// (which carries 3) answered or the 120 s cap ends the hold. Control: the
// runner recorded and the slot freed before the read -> the poll carries 3
// and its answer ends the hold at hold-seconds, DELETE still pending.
func TestAPollWhoseOwnRunnersWereReadBeforeAReleaseEarnsNoHoldCredit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		interleave bool
		end        string // "answer" (the next poll's), "cap"
	}{
		{"recorded and released between the reads, the next poll's answer ends it", true, "answer"},
		{"recorded and released between the reads, the cap ends it", true, "cap"},
		{"control: recorded and released before the read", false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := &holdClock{t: time.Unix(1_000_000, 0)}
			b := capacity.NewBroker(4)
			b.SetClock(clk.now)
			b.SetHold(20*time.Second, 120*time.Second)
			ci := b.Register("ci", 0)
			ci.SetDemand(0)
			for range 2 { // one runner recorded, the second job's lease just taken
				if _, err := ci.Acquire(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			dv := b.Reserve()
			b.Reserve() // the pool is full
			var runners atomic.Int32
			runners.Store(1)
			record := func() { runners.Store(2); dv.Release() }
			if !tc.interleave {
				record()
			}
			var once sync.Once
			own := func() int {
				n := int(runners.Load())
				if tc.interleave {
					once.Do(record)
				}
				return n
			}
			sess := &deleteGate{fakeSession: newFakeSession(), gate: make(chan struct{}), entered: make(chan struct{}, 1)}
			l := &Loop{Client: sess, Scaler: &fakeScaler{}, Advertised: func() (int, uint64) { return ci.AdvertisedFrom(own, 4) },
				Watch: ci, Logger: slog.New(slog.DiscardHandler)}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- l.Run(ctx) }()
			t.Cleanup(func() { cancel(); <-done })
			var openGate sync.Once
			release := func() { openGate.Do(func() { close(sess.gate) }) }
			t.Cleanup(release) // runs first: the loop leaves DeleteMessage

			eventually(t, time.Second, func() bool { return len(sess.capacities()) == 1 }, "no poll")
			sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: &scaleset.RunnerScaleSetStatistic{}})
			select {
			case <-sess.entered:
			case <-time.After(time.Second):
				t.Fatal("the answer was not applied: no DELETE")
			}
			first := sess.capacities()[0]
			if !tc.interleave && first != 3 {
				t.Fatalf("control: the first poll carried %d, want 3", first)
			}
			clk.advance(19 * time.Second)
			if got := holdClaim(b); got != string(capacity.BusyCIWaiting) {
				t.Fatalf("control: inside hold-seconds a claim got %q, want ci-waiting", got)
			}
			clk.advance(time.Second)
			got := holdClaim(b)
			if !tc.interleave {
				if got != "granted" {
					t.Fatalf("control: the first poll carried the freed slot and its answer was applied: a claim at hold-seconds got %q, want granted", got)
				}
				return
			}
			if first < 3 && got != string(capacity.BusyCIWaiting) {
				t.Fatalf("at hold-seconds, DELETE pending, a claim got %q, want ci-waiting: the applied poll carried %d, not the freed slot (3), yet earned the release's credit", got, first)
			}
			switch tc.end {
			case "answer":
				release()
				eventually(t, time.Second, func() bool { return len(sess.capacities()) == 2 }, "no second poll")
				if got := sess.capacities()[1]; got != 3 {
					t.Fatalf("the second poll carried %d, want 3", got)
				}
				sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 2, Statistics: &scaleset.RunnerScaleSetStatistic{}})
				eventually(t, time.Second, func() bool { return len(sess.capacities()) == 3 }, "no third poll")
				if got := holdClaim(b); got != "granted" {
					t.Fatalf("the poll that carried 3 was answered: a claim got %q, want granted", got)
				}
			case "cap":
				clk.advance(99 * time.Second)
				if got := holdClaim(b); got != string(capacity.BusyCIWaiting) {
					t.Fatalf("control: 1 s before the cap a claim got %q, want ci-waiting", got)
				}
				clk.advance(time.Second)
				if got := holdClaim(b); got != "granted" {
					t.Fatalf("at the 120 s cap, DELETE pending, a claim got %q, want granted", got)
				}
			}
		})
	}
}

// zeroOwn is a set with no runners of its own, for AdvertisedFrom.
func zeroOwn() int { return 0 }
