package poll

// Pins what the loop tells its Watch, which the slot pool's hold after a
// freed slot reads (Codex r2 P1-2): a poll opens carrying the current
// value; a notification whose value did not change re-affirms the open
// poll; an answer closes it ok only once Scale has returned, an error (of
// the poll or of Scale) closes it failed, and the loop's own re-poll cancel
// closes nothing. Its HTTP request tells when it is at GitHub, through
// WireClient (Codex r3 P1, Opus r3 P2-1); only the capacity-bearing message
// GET does, never a session refresh on its context (Codex r4 P2-2).

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"
)

type watchLog struct {
	mu     sync.Mutex
	events []string
}

func (w *watchLog) PollOpen(uint64) { w.add("open") }
func (w *watchLog) PollOnWire(open bool) {
	if open {
		w.add("wire")
	} else {
		w.add("unwire")
	}
}
func (w *watchLog) PollClosed(ok bool) {
	if ok {
		w.add("ok")
	} else {
		w.add("failed")
	}
}
func (w *watchLog) add(e string) { w.mu.Lock(); w.events = append(w.events, e); w.mu.Unlock() }
func (w *watchLog) get() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.events)
}

func TestThePollTellsItsWatch(t *testing.T) {
	w := &watchLog{}
	h := start(t, 4, func(l *Loop) { l.Watch = w; l.Coalesce = 50 * time.Millisecond })
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	h.sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1})
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 2 }, "no second poll")
	h.change(4) // same value: the open poll is current
	eventually(t, time.Second, func() bool { return len(w.get()) == 4 }, "no affirm")
	h.change(3) // a re-poll: the cancel closes nothing
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 3 }, "no re-poll")
	eventually(t, time.Second, func() bool { return len(w.get()) == 5 }, "no open for the re-poll")
	if got, want := w.get(), []string{"open", "ok", "open", "open", "open"}; !slices.Equal(got, want) {
		t.Fatalf("watch saw %q, want %q", got, want)
	}
}

func TestAFailedPollClosesFailed(t *testing.T) {
	sess := newFakeSession()
	sess.err = errors.New("429")
	w := &watchLog{}
	l := &Loop{Client: sess, Scaler: &fakeScaler{}, Advertised: func() (int, uint64) { return 1, 0 }, Watch: w, Logger: slog.New(slog.DiscardHandler)}
	if err := l.Run(context.Background()); err == nil {
		t.Fatal("control: the poll failed")
	}
	if got := w.get(); !slices.Equal(got, []string{"open", "failed"}) {
		t.Fatalf("watch saw %q, want open, failed", got)
	}
}

// A change between values the wire carries the same (above MaxInt32, or
// below 0) is no change: no re-poll. Control: TestAChangeRePollsWithTheNewValue.
// (Codex r2 P3-1)
func TestAChangeTheWireCannotCarryDoesNotRePoll(t *testing.T) {
	h := start(t, math.MaxInt32+5, func(l *Loop) { l.Coalesce = 20 * time.Millisecond })
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	h.change(math.MaxInt32 + 9)
	time.Sleep(200 * time.Millisecond)
	h.change(-1)
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 2 }, "control: a change to 0 re-polls")
	h.change(-7)
	time.Sleep(200 * time.Millisecond)
	if c := h.sess.capacities(); len(c) != 2 || h.stats.RePolls.Load() != 1 {
		t.Fatalf("polls %v re-polls %d: a change the wire cannot carry must not re-poll", c, h.stats.RePolls.Load())
	}
}

// scaleSees records what the watch had heard when Scale ran.
type scaleSees struct {
	w    *watchLog
	err  error
	mu   sync.Mutex
	seen [][]string
}

func (s *scaleSees) Scale(_ context.Context, m *scaleset.RunnerScaleSetMessage) error {
	if m == nil || m.MessageID <= 0 { // an idle poll, or the session's initial statistics
		return nil
	}
	s.mu.Lock()
	s.seen = append(s.seen, s.w.get())
	s.mu.Unlock()
	return s.err
}

// An answer closes the poll only once Scale has returned: a job it offers
// has passed AcquireJobs and is demand by then. Control: after Scale the
// watch hears ok.
func TestThePollClosesOnlyOnceScaleReturns(t *testing.T) {
	w := &watchLog{}
	sc := &scaleSees{w: w}
	h := start(t, 1, func(l *Loop) { l.Watch = w; l.Scaler = sc })
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 1 }, "no poll")
	h.sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1})
	eventually(t, time.Second, func() bool { return len(h.sess.capacities()) == 2 }, "no second poll")
	sc.mu.Lock()
	seen := slices.Clone(sc.seen)
	sc.mu.Unlock()
	if len(seen) != 1 || !slices.Equal(seen[0], []string{"open"}) {
		t.Fatalf("at Scale the watch had heard %q, want only [open]: the poll closes after Scale", seen)
	}
	if got := w.get(); len(got) < 2 || got[1] != "ok" {
		t.Fatalf("control: after Scale the watch heard %q, want ok", got)
	}
}

// A Scale error closes the poll failed.
func TestAScaleErrorClosesThePollFailed(t *testing.T) {
	sess := newFakeSession()
	sess.send(&scaleset.RunnerScaleSetMessage{MessageID: 1})
	w := &watchLog{}
	l := &Loop{Client: sess, Scaler: &scaleSees{w: w, err: errors.New("acquire: 500")}, Advertised: func() (int, uint64) { return 1, 0 }, Watch: w, Logger: slog.New(slog.DiscardHandler)}
	if err := l.Run(context.Background()); err == nil {
		t.Fatal("control: Scale failed")
	}
	if got := w.get(); !slices.Equal(got, []string{"open", "failed"}) {
		t.Fatalf("watch saw %q, want open, failed", got)
	}
}

// httpSession polls a real HTTP server through WireClient, as the SDK's
// session client does with the client it is given: a GET to the session's
// message queue URL carrying the capacity header. first, when set, is sent
// before it on the poll's context (a session refresh's PATCH, say).
type httpSession struct {
	*fakeSession
	url    string
	client *http.Client
	first  *http.Request
}

func (s *httpSession) Session() scaleset.RunnerScaleSetSession {
	sess := s.fakeSession.Session()
	sess.MessageQueueURL = s.url + "/queue"
	return sess
}

func (s *httpSession) GetMessage(ctx context.Context, _, capacity int) (*scaleset.RunnerScaleSetMessage, error) {
	if s.first != nil {
		resp, err := WireClient(s.client).Do(s.first.WithContext(ctx))
		if err != nil {
			return nil, err
		}
		_ = resp.Body.Close()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url+"/queue?lastMessageId=3", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set(scaleset.HeaderScaleSetMaxCapacity, strconv.Itoa(capacity))
	resp, err := WireClient(s.client).Do(req)
	if err != nil {
		return nil, err
	}
	_ = resp.Body.Close()
	return nil, errors.New(resp.Status)
}

// The poll's request tells the watch when it is at GitHub (written, no
// answer yet) and when it is not (the answer came back). Controls: a
// request outside a poll tells nothing.
func TestThePollsRequestTellsWhenItIsAtGitHub(t *testing.T) {
	arrived, answer := make(chan struct{}, 1), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrived <- struct{}{}
		<-answer
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	var once sync.Once
	release := func() { once.Do(func() { close(answer) }) }
	defer release()
	w := &watchLog{}
	sess := &httpSession{fakeSession: newFakeSession(), url: srv.URL, client: srv.Client()}
	l := &Loop{Client: sess, Scaler: &fakeScaler{}, Advertised: func() (int, uint64) { return 1, 0 }, Watch: w, Logger: slog.New(slog.DiscardHandler)}
	done := make(chan error, 1)
	go func() { done <- l.Run(context.Background()) }()
	<-arrived
	eventually(t, time.Second, func() bool { return slices.Equal(w.get(), []string{"open", "wire"}) }, "the request is at GitHub: want open, wire")
	release()
	if err := <-done; err == nil {
		t.Fatal("control: the poll failed")
	}
	if got := w.get(); !slices.Equal(got, []string{"open", "wire", "unwire", "failed"}) {
		t.Fatalf("watch saw %q, want open, wire, unwire, failed", got)
	}

	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	resp, err := WireClient(srv.Client()).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got := w.get(); len(got) != 4 {
		t.Fatalf("control: a request outside a poll told the watch: %q", got)
	}
}

// Only the capacity-bearing message GET tells the watch. A request on the
// poll's context that is not it (a session refresh's PATCH, a GET without
// the capacity header, a GET elsewhere) is never "at GitHub", even while it
// waits there. Control: the poll after it is.
func TestOnlyTheCapacityPollTellsTheWatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method string
		path   string
		header bool
	}{
		{"session refresh", http.MethodPatch, "/_apis/runtime/runnerscalesets/1/sessions/s", false},
		{"no capacity header", http.MethodGet, "/queue", false},
		{"capacity header elsewhere", http.MethodGet, "/other", true},
		{"not a GET", http.MethodPost, "/queue", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arrived, answer := make(chan string, 2), make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrived <- r.Method + " " + r.URL.Path
				<-answer
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			defer srv.Close()
			var once sync.Once
			release := func() { once.Do(func() { close(answer) }) }
			defer release()
			first, _ := http.NewRequest(tc.method, srv.URL+tc.path, nil)
			if tc.header {
				first.Header.Set(scaleset.HeaderScaleSetMaxCapacity, "1")
			}
			w := &watchLog{}
			sess := &httpSession{fakeSession: newFakeSession(), url: srv.URL, client: srv.Client(), first: first}
			l := &Loop{Client: sess, Scaler: &fakeScaler{}, Advertised: func() (int, uint64) { return 1, 0 }, Watch: w, Logger: slog.New(slog.DiscardHandler)}
			done := make(chan error, 1)
			go func() { done <- l.Run(context.Background()) }()
			<-arrived
			time.Sleep(50 * time.Millisecond) // its request is written
			if got := w.get(); !slices.Equal(got, []string{"open"}) {
				t.Fatalf("%s told the watch %q, want only open: it is not the capacity poll", tc.name, got)
			}
			answer <- struct{}{}
			<-arrived
			eventually(t, time.Second, func() bool { return slices.Equal(w.get(), []string{"open", "wire"}) }, "control: the capacity poll after it is at GitHub: want open, wire")
			release()
			<-done
		})
	}
}
