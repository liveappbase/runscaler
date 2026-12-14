package poll

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/google/uuid"
)

// raceClient's first GetMessage completes at the moment the loop cancels it
// for a re-poll: it answers with first (or with ctx.Err() when first is
// nil). Later polls block until the run ends.
type raceClient struct {
	mu       sync.Mutex
	polls    int
	first    *result
	caps     []int
	deleted  []int
	firstSet chan struct{}
}

func (c *raceClient) Session() scaleset.RunnerScaleSetSession {
	return scaleset.RunnerScaleSetSession{SessionID: uuid.New(), Statistics: &scaleset.RunnerScaleSetStatistic{}}
}

func (c *raceClient) GetMessage(ctx context.Context, _, capacity int) (*scaleset.RunnerScaleSetMessage, error) {
	c.mu.Lock()
	c.polls++
	n := c.polls
	c.caps = append(c.caps, capacity)
	c.mu.Unlock()
	<-ctx.Done()
	if n == 1 && c.first != nil {
		return c.first.msg, c.first.err
	}
	return nil, ctx.Err()
}

func (c *raceClient) DeleteMessage(_ context.Context, id int) error {
	c.mu.Lock()
	c.deleted = append(c.deleted, id)
	c.mu.Unlock()
	return nil
}

func (c *raceClient) pollCount() int { c.mu.Lock(); defer c.mu.Unlock(); return c.polls }

func runRace(t *testing.T, first *result, mutate ...func(*Loop)) (*raceClient, *fakeScaler, *Stats, chan error, func(v int)) {
	t.Helper()
	c := &raceClient{first: first}
	sc := &fakeScaler{}
	stats := &Stats{}
	changes := make(chan struct{}, 1)
	var mu sync.Mutex
	value := 4
	l := &Loop{Client: c, Scaler: sc, Changes: changes, Stats: stats, Coalesce: 10 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
		Advertised: func() (int, uint64) { mu.Lock(); defer mu.Unlock(); return value, 0 }}
	for _, m := range mutate {
		m(l)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	change := func(v int) {
		mu.Lock()
		value = v
		mu.Unlock()
		changes <- struct{}{}
	}
	eventually(t, time.Second, func() bool { return c.pollCount() == 1 }, "no poll")
	return c, sc, stats, done, change
}

// A 429 that completes as the re-poll timer fires is counted and ends the
// session (reconnect with backoff), not dropped.
func TestARePollKeepsACompleted429(t *testing.T) {
	rl := &scaleset.RateLimitError{StatusCode: http.StatusTooManyRequests}
	_, _, stats, done, change := runRace(t, &result{err: rl})
	change(2)
	select {
	case err := <-done:
		if !errors.Is(err, rl) {
			t.Fatalf("Run = %v, want the 429", err)
		}
		done <- err // for the cleanup
	case <-time.After(2 * time.Second):
		t.Fatal("a completed 429 was dropped by the re-poll")
	}
	if stats.RateLimited.Load() != 1 {
		t.Fatalf("429 counted %d, want 1", stats.RateLimited.Load())
	}
}

// An idle answer that completes as the re-poll fires is handled as an idle
// poll (Scale(nil) refreshes the cached statistics).
func TestARePollKeepsACompletedIdlePoll(t *testing.T) {
	for _, completed := range []bool{true, false} {
		var first *result
		if completed {
			first = &result{}
		}
		c, sc, stats, _, change := runRace(t, first, func(l *Loop) { l.IdleRefresh = time.Hour })
		change(2)
		eventually(t, 2*time.Second, func() bool { return c.pollCount() == 2 }, "no second poll")
		if completed && sc.idles.Load() != 1 {
			t.Fatalf("a completed idle poll was dropped: Scale(nil) %d times", sc.idles.Load())
		}
		if !completed && (sc.idles.Load() != 0 || stats.RePolls.Load() != 1) {
			t.Fatalf("control: a poll the loop cancelled is no idle poll: Scale(nil) %d, re-polls %d", sc.idles.Load(), stats.RePolls.Load())
		}
	}
}

// A completed message is handled and acked even when the re-poll fires.
func TestARePollKeepsACompletedMessage(t *testing.T) {
	c, sc, _, _, change := runRace(t, &result{msg: &scaleset.RunnerScaleSetMessage{MessageID: 9}})
	change(2)
	eventually(t, 2*time.Second, func() bool { return sc.has(9) }, "a completed message was dropped")
	eventually(t, time.Second, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return len(c.deleted) == 1 && c.deleted[0] == 9 }, "not acked")
}

// Under steady churn every poll is cancelled; the cached statistics are
// still re-applied once IdleRefresh has passed since the last Scale.
func TestCancelledPollsStillRefreshTheIdleStatistics(t *testing.T) {
	for _, refresh := range []time.Duration{time.Nanosecond, time.Hour} {
		c, sc, _, _, change := runRace(t, nil, func(l *Loop) { l.IdleRefresh = refresh })
		change(2)
		eventually(t, 2*time.Second, func() bool { return c.pollCount() == 2 }, "no re-poll")
		got := sc.idles.Load()
		if refresh == time.Nanosecond && got != 1 {
			t.Fatalf("IdleRefresh passed: a cancelled poll with no message must call Scale(nil), got %d", got)
		}
		if refresh == time.Hour && got != 0 {
			t.Fatalf("control: within IdleRefresh no Scale(nil), got %d", got)
		}
	}
}

func TestIdleRefreshDefaultIsFiftySeconds(t *testing.T) {
	if got := (&Loop{}).idleRefresh(); got != 50*time.Second {
		t.Fatalf("idle refresh %v", got)
	}
}

// The wire value is bounded to [0, MaxInt32], as the SDK listener did.
func TestTheWireValueIsBounded(t *testing.T) {
	for _, tt := range []struct{ advertised, want int }{{math.MaxInt, math.MaxInt32}, {-5, 0}, {3, 3}} {
		c := &raceClient{}
		l := &Loop{Client: c, Scaler: &fakeScaler{}, Advertised: func() (int, uint64) { return tt.advertised, 0 }, Logger: slog.New(slog.DiscardHandler)}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- l.Run(ctx) }()
		eventually(t, time.Second, func() bool { return c.pollCount() == 1 }, "no poll")
		cancel()
		<-done
		if c.caps[0] != tt.want {
			t.Fatalf("advertised %d: GetMessage carried %d, want %d", tt.advertised, c.caps[0], tt.want)
		}
	}
}
