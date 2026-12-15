package controller

// Pins that the 10-minute bound on a speculative acquisition needs no other
// call (Codex r6 P2-2, Opus r6 P3-1): after a failed acquire, with no poll,
// reconnect or runner event, a claim is busy ci-waiting a second before the
// bound and granted at it, while demand the statistics confirm still
// blocks. The expiry timer stops once nothing speculative is left (fresh
// statistics count the jobs) and at Shutdown, so no timer outlives them.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
)

// fakeTimers is the expiry timer on clk: advanceTo moves clk and runs the
// timers due by then.
type fakeTimers struct {
	mu     sync.Mutex
	clk    *stepClock
	timers []*fakeTimer
}

type fakeTimer struct {
	at          time.Time
	f           func()
	done, fired bool
}

func (ft *fakeTimers) afterFunc(d time.Duration, f func()) func() bool {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	t := &fakeTimer{at: ft.clk.now().Add(d), f: f}
	ft.timers = append(ft.timers, t)
	return func() bool {
		ft.mu.Lock()
		defer ft.mu.Unlock()
		live := !t.done
		t.done = true
		return live
	}
}

func (ft *fakeTimers) advanceTo(at time.Time) {
	ft.clk.set(at)
	for {
		ft.mu.Lock()
		var due *fakeTimer
		for _, t := range ft.timers {
			if !t.done && !t.at.After(at) {
				due = t
				break
			}
		}
		if due != nil {
			due.done, due.fired = true, true
		}
		ft.mu.Unlock()
		if due == nil {
			return
		}
		due.f()
	}
}

// live counts the timers armed and neither stopped nor fired.
func (ft *fakeTimers) live() int {
	ft.mu.Lock()
	defer ft.mu.Unlock()
	n := 0
	for _, t := range ft.timers {
		if !t.done {
			n++
		}
	}
	return n
}

func newExpiryHandler(t *testing.T) (*capacity.Broker, *ScaleSetController, *MessageHandler, *fakeAcquirer, *fakeTimers, time.Time) {
	t.Helper()
	start := time.Unix(1_000_000, 0)
	clk := &stepClock{t: start}
	ft := &fakeTimers{clk: clk}
	b, s, h, acq := newDemandHandler(t, 1, withClock(clk.now), withAfterFunc(ft.afterFunc))
	acq.err = errors.New("connection reset by peer")
	return b, s, h, acq, ft, start
}

func TestASpeculativeAcquisitionExpiresWithNoOtherCall(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		t.Run(map[bool]string{false: "speculative only", true: "the statistics confirm one job"}[confirmed], func(t *testing.T) {
			b, _, h, _, ft, start := newExpiryHandler(t)
			assigned := 0
			if confirmed {
				assigned = 1
			}
			msg := &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(assigned), JobAvailableMessages: jobs(7)}
			if err := h.Scale(context.Background(), msg); err == nil {
				t.Fatal("want the acquire error")
			}
			// A confirmed job's runner start, held to retry later, may
			// hold the slot for a moment (busy full): blocked either way.
			ft.advanceTo(start.Add(acquiredMaxAge - time.Second))
			if got := claim(b); got == "granted" {
				t.Fatalf("control: 1 s before the age limit a claim got %q, want busy", got)
			}
			ft.advanceTo(start.Add(acquiredMaxAge))
			got := claim(b)
			if !confirmed && got != "granted" {
				t.Fatalf("at the age limit, with no other call, a claim got %q, want granted", got)
			}
			if confirmed && got == "granted" {
				t.Fatal("at the age limit a claim was granted: the job the statistics confirm still waits")
			}
			if n := ft.live(); n != 0 {
				t.Errorf("%d expiry timers live after the expiry, want 0", n)
			}
		})
	}
}

// The timer stops when fresh statistics count the jobs, and at Shutdown.
func TestTheExpiryTimerStopsWhenNothingIsLeftToExpire(t *testing.T) {
	t.Run("fresh statistics", func(t *testing.T) {
		_, _, h, acq, ft, _ := newExpiryHandler(t)
		if err := h.Scale(context.Background(), offer7()); err == nil {
			t.Fatal("want the acquire error")
		}
		if n := ft.live(); n != 1 {
			t.Fatalf("control: %d expiry timers live after a failed acquire, want 1", n)
		}
		acq.err = nil
		if err := h.Scale(context.Background(), initialMessage(1)); err != nil {
			t.Fatal(err)
		}
		if n := ft.live(); n != 0 {
			t.Errorf("%d expiry timers live once fresh statistics count the job, want 0", n)
		}
	})
	t.Run("shutdown", func(t *testing.T) {
		_, s, h, _, ft, _ := newExpiryHandler(t)
		if err := h.Scale(context.Background(), offer7()); err == nil {
			t.Fatal("want the acquire error")
		}
		s.Shutdown(context.Background())
		if n := ft.live(); n != 0 {
			t.Errorf("%d expiry timers live after Shutdown, want 0", n)
		}
		s.publishDemand(false)
		if n := ft.live(); n != 0 {
			t.Errorf("%d expiry timers live after a publish past Shutdown, want 0", n)
		}
	})
}
