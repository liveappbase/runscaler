package controller

// Pins what the broker sees after an AcquireJobs call fails (Opus r5 P2-1,
// Codex r5 P1), with the release hold off: GitHub may have assigned the
// offered jobs before the error (a 502, a reset, a timeout), so they stay
// demand until fresh statistics from GitHub count them (the next session's
// initial message) or 10 minutes pass. A job GitHub did not give, in a
// successful answer, drops at once, and an error before the RPC was sent
// leaves nothing behind.

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/metrics"
)

type stepClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *stepClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *stepClock) set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

func offer7() *scaleset.RunnerScaleSetMessage {
	return &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0), JobAvailableMessages: jobs(7)}
}

// After a failed acquire the offered job is demand: a claim is busy
// ci-waiting and the broker counts a waiter. It stays so until the next
// session's initial statistics: 0 assigned lets a claim through, 1 assigned
// keeps it busy (the statistics count it now). Control: a successful
// answer without the job drops it at once.
func TestAFailedAcquireKeepsTheOfferedJobsAsDemand(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fail     bool
		next     int // the next session's assigned jobs, -1: none yet
		wantNext capacity.Busy
	}{
		{"failed, no new session yet", true, -1, capacity.BusyCIWaiting},
		{"failed, new session counts it", true, 1, capacity.BusyCIWaiting},
		{"failed, new session says none", true, 0, "granted"},
		{"answered without the job", false, -1, "granted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, s, h, acq := newDemandHandler(t, 1)
			if tc.fail {
				acq.err = errors.New("context deadline exceeded")
			} else {
				acq.grant = func([]int64) []int64 { return nil }
			}
			err := h.Scale(context.Background(), offer7())
			if tc.fail && err == nil {
				t.Fatal("Scale() = nil, want the acquire error (the message stays unacked)")
			}
			if !tc.fail && err != nil {
				t.Fatal(err)
			}
			after := claim(b)
			if tc.fail {
				if after != capacity.BusyCIWaiting {
					t.Fatalf("after a failed acquire a claim got %q, want busy ci-waiting: GitHub may have assigned the job", after)
				}
				if w := b.Snapshot().Waiters; w < 1 {
					t.Fatalf("after a failed acquire waiters = %d, want >= 1", w)
				}
			} else if after != "granted" {
				t.Fatalf("control: a job GitHub did not give drops at once, got %q", after)
			}
			if tc.next < 0 {
				return
			}
			next := NewMessageHandler(acq, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
			if err := next.Scale(context.Background(), initialMessage(tc.next)); err != nil {
				t.Fatal(err)
			}
			if got := claim(b); got != tc.wantNext {
				t.Fatalf("after the next session's statistics (%d assigned) a claim got %q, want %q", tc.next, got, tc.wantNext)
			}
		})
	}
}

// With no fresh statistics, the job a failed acquire may have taken stops
// being demand after 10 minutes. Control: a second before, it still waits.
func TestAFailedAcquiresJobsAgeOut(t *testing.T) {
	start := time.Unix(1_000_000, 0)
	clk := &stepClock{t: start}
	b, s, h, acq := newDemandHandler(t, 1, withClock(clk.now))
	acq.err = errors.New("connection reset by peer")
	if err := h.Scale(context.Background(), offer7()); err == nil {
		t.Fatal("want the acquire error")
	}
	clk.set(start.Add(acquiredMaxAge - time.Second))
	s.publishDemand(false)
	if got := claim(b); got != capacity.BusyCIWaiting {
		t.Fatalf("control: 1 s before the age limit a claim got %q, want busy ci-waiting", got)
	}
	clk.set(start.Add(acquiredMaxAge))
	s.publishDemand(false)
	if got := claim(b); got != "granted" {
		t.Fatalf("at the age limit a claim got %q, want granted", got)
	}
}

// An error before the RPC was sent (the message's desired count failed)
// leaves no demand behind: GitHub never saw a request. Control: the
// acquirer was not called.
func TestAnErrorBeforeTheAcquireRPCLeavesNoDemand(t *testing.T) {
	b, _, h, acq := newDemandHandler(t, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := h.Scale(ctx, offer7()); err == nil {
		t.Fatal("want the desired count's error")
	}
	if len(acq.calls) != 0 {
		t.Fatalf("control: AcquireJobs calls %v, want none", acq.calls)
	}
	if got := claim(b); got != "granted" {
		t.Fatalf("a claim got %q, want granted: no acquire was sent", got)
	}
}
