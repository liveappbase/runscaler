package poll

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/google/uuid"
)

type call struct {
	capacity int
	ctx      context.Context
}

// fakeSession holds messages until they are deleted, as the service does: a
// cancelled poll acks nothing, so its message comes again.
type fakeSession struct {
	mu        sync.Mutex
	calls     []call
	queue     []*scaleset.RunnerScaleSetMessage
	deleted   []int
	push      chan struct{}
	err       error
	lateReply bool // answer with the message even after the poll was cancelled
}

func newFakeSession() *fakeSession { return &fakeSession{push: make(chan struct{}, 16)} }

func (f *fakeSession) Session() scaleset.RunnerScaleSetSession {
	return scaleset.RunnerScaleSetSession{SessionID: uuid.New(), Statistics: &scaleset.RunnerScaleSetStatistic{}}
}

func (f *fakeSession) GetMessage(ctx context.Context, last, capacity int) (*scaleset.RunnerScaleSetMessage, error) {
	f.mu.Lock()
	f.calls = append(f.calls, call{capacity: capacity, ctx: ctx})
	err := f.err
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	for {
		f.mu.Lock()
		if len(f.queue) > 0 && (ctx.Err() == nil || f.lateReply) {
			m := f.queue[0]
			f.mu.Unlock()
			return m, nil
		}
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			f.mu.Lock()
			late := f.lateReply && len(f.queue) > 0
			var m *scaleset.RunnerScaleSetMessage
			if late {
				m = f.queue[0]
			}
			f.mu.Unlock()
			if late {
				return m, nil
			}
			return nil, ctx.Err()
		case <-f.push:
		}
	}
}

func (f *fakeSession) DeleteMessage(_ context.Context, id int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, id)
	if len(f.queue) > 0 && f.queue[0].MessageID == id {
		f.queue = f.queue[1:]
	}
	return nil
}

func (f *fakeSession) send(m *scaleset.RunnerScaleSetMessage) {
	f.mu.Lock()
	f.queue = append(f.queue, m)
	f.mu.Unlock()
	f.push <- struct{}{}
}

func (f *fakeSession) capacities() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int, len(f.calls))
	for i, c := range f.calls {
		out[i] = c.capacity
	}
	return out
}

type fakeScaler struct {
	mu    sync.Mutex
	seen  []int
	idles atomic.Int32 // Scale(nil) calls
}

func (s *fakeScaler) Scale(_ context.Context, m *scaleset.RunnerScaleSetMessage) error {
	if m == nil {
		s.idles.Add(1)
		return nil
	}
	s.mu.Lock()
	s.seen = append(s.seen, m.MessageID)
	s.mu.Unlock()
	return nil
}

func (s *fakeScaler) has(id int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, x := range s.seen {
		if x == id {
			return true
		}
	}
	return false
}

type harness struct {
	sess    *fakeSession
	scaler  *fakeScaler
	value   atomic.Int64
	changes chan struct{}
	stats   *Stats
	cancel  context.CancelFunc
	done    chan error
}

func start(t *testing.T, initial int, mutate ...func(*Loop)) *harness {
	t.Helper()
	h := &harness{sess: newFakeSession(), scaler: &fakeScaler{}, changes: make(chan struct{}, 1), stats: &Stats{}, done: make(chan error, 1)}
	h.value.Store(int64(initial))
	l := &Loop{Client: h.sess, Scaler: h.scaler, Advertised: func() (int, uint64) { return int(h.value.Load()), 0 }, Changes: h.changes, Stats: h.stats, Logger: slog.New(slog.DiscardHandler)}
	for _, m := range mutate {
		m(l)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	go func() { h.done <- l.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-h.done })
	return h
}

func (h *harness) change(v int) {
	h.value.Store(int64(v))
	select {
	case h.changes <- struct{}{}:
	default:
	}
}

func eventually(t *testing.T, within time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestEachPollCarriesTheAdvertisedValue(t *testing.T) {
	for _, v := range []int{1, 4} {
		h := start(t, v)
		eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
		if got := h.sess.capacities()[0]; got != v {
			t.Fatalf("GetMessage carried %d, want advertised %d", got, v)
		}
		if h.stats.Advertised.Load() != int64(v) {
			t.Fatalf("healthz advertised %d", h.stats.Advertised.Load())
		}
	}
}

func TestAChangeRePollsWithTheNewValue(t *testing.T) {
	h := start(t, 4)
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	h.change(3)
	eventually(t, 2*time.Second, func() bool { c := h.sess.capacities(); return len(c) == 2 && c[1] == 3 }, "the next poll must carry the lower value within 2 s")
	if h.stats.RePolls.Load() != 1 {
		t.Fatalf("re-polls %d, want 1", h.stats.RePolls.Load())
	}
}

func TestANotificationWithoutAChangeDoesNotCancel(t *testing.T) {
	h := start(t, 4)
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	h.change(4)
	time.Sleep(1500 * time.Millisecond)
	if n := len(h.sess.capacities()); n != 1 || h.stats.RePolls.Load() != 0 {
		t.Fatalf("polls %d re-polls %d: an unchanged value must not cancel the poll", n, h.stats.RePolls.Load())
	}
}

func TestChangesWithinASecondMakeOneRePoll(t *testing.T) {
	h := start(t, 10)
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	for v := 9; v >= 0; v-- {
		h.change(v)
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond)
	c := h.sess.capacities()
	if len(c) != 2 || c[1] != 0 || h.stats.RePolls.Load() != 1 {
		t.Fatalf("10 changes in 1 s: polls %v, re-polls %d; want one re-poll carrying 0", c, h.stats.RePolls.Load())
	}
}

func TestCoalesceDefaultIsOneSecond(t *testing.T) {
	if got := (&Loop{}).coalesce(); got != time.Second {
		t.Fatalf("coalesce %v", got)
	}
}

func TestACancelledPollLosesNoMessage(t *testing.T) {
	h := start(t, 4)
	h.sess.mu.Lock()
	h.sess.lateReply = true
	h.sess.mu.Unlock()
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	h.sess.mu.Lock()
	h.sess.queue = append(h.sess.queue, &scaleset.RunnerScaleSetMessage{MessageID: 7})
	h.sess.mu.Unlock()
	h.change(2)
	eventually(t, 3*time.Second, func() bool { return h.scaler.has(7) }, "the message of a cancelled poll was lost")
	h.sess.mu.Lock()
	defer h.sess.mu.Unlock()
	if len(h.sess.deleted) != 1 || h.sess.deleted[0] != 7 {
		t.Fatalf("deleted %v, want [7] once scaled", h.sess.deleted)
	}
}

func TestMessagesAreScaledThenDeleted(t *testing.T) {
	h := start(t, 4)
	h.sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: &scaleset.RunnerScaleSetStatistic{}})
	eventually(t, time.Second, func() bool { return h.scaler.has(1) }, "message not scaled")
	eventually(t, time.Second, func() bool { h.sess.mu.Lock(); defer h.sess.mu.Unlock(); return len(h.sess.deleted) == 1 }, "message not deleted")
}

func TestAnAcquireAtZeroIsCounted(t *testing.T) {
	for _, v := range []int{0, 1} {
		h := start(t, v)
		h.sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1, JobAvailableMessages: []*scaleset.JobAvailable{{}}})
		eventually(t, time.Second, func() bool { return h.scaler.has(1) }, "not scaled")
		want := int64(0)
		if v == 0 {
			want = 1
		}
		if got := h.stats.AcquiresAtZero.Load(); got != want {
			t.Fatalf("advertised %d: acquires at 0 = %d, want %d", v, got, want)
		}
	}
}

func TestErrorsAreCounted(t *testing.T) {
	for _, tt := range []struct {
		err          error
		rate, server int64
	}{
		{&scaleset.RateLimitError{StatusCode: http.StatusTooManyRequests}, 1, 0},
		{fmt.Errorf("failed to get next message: %w", errors.New(`request GET https://x failed(status="503 Service Unavailable"): unexpected status code 503 Service Unavailable`)), 0, 1},
		{errors.New("dial tcp: no route"), 0, 0},
	} {
		sess := newFakeSession()
		sess.err = tt.err
		stats := &Stats{}
		l := &Loop{Client: sess, Scaler: &fakeScaler{}, Advertised: func() (int, uint64) { return 1, 0 }, Stats: stats, Logger: slog.New(slog.DiscardHandler)}
		if err := l.Run(context.Background()); !errors.Is(err, tt.err) {
			t.Fatalf("Run = %v, want the poll error", err)
		}
		if stats.RateLimited.Load() != tt.rate || stats.ServerErrors.Load() != tt.server {
			t.Fatalf("%v: 429 %d 5xx %d", tt.err, stats.RateLimited.Load(), stats.ServerErrors.Load())
		}
	}
}

// A draining set takes no new work (Codex r4 P2-3): once Draining is true,
// a change re-polls with 0 and an offer is not an acquire at 0 (the handler
// does not acquire it). Control: before the drain the poll carries the
// value.
func TestADrainingLoopAdvertisesZero(t *testing.T) {
	var draining atomic.Bool
	h := start(t, 3, func(l *Loop) { l.Draining = draining.Load; l.Coalesce = 20 * time.Millisecond })
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	if got := h.sess.capacities()[0]; got != 3 {
		t.Fatalf("control: before the drain the poll carries 3, got %d", got)
	}
	draining.Store(true)
	h.change(3) // the drain's own signal: the advertised value is unchanged
	eventually(t, time.Second, func() bool { c := h.sess.capacities(); return len(c) == 2 && c[1] == 0 }, "a draining set must re-poll with 0")
	h.sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1, JobAvailableMessages: []*scaleset.JobAvailable{{}}})
	eventually(t, time.Second, func() bool { return h.scaler.has(1) }, "not scaled")
	if got := h.stats.AcquiresAtZero.Load(); got != 0 {
		t.Fatalf("an offer to a draining set is not acquired: acquires at 0 = %d, want 0", got)
	}
	if got := h.stats.Advertised.Load(); got != 0 {
		t.Fatalf("healthz advertised %d, want 0 while draining", got)
	}
}
