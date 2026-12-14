package main

// Pins the hold after a freed slot against a set's real poll path (Codex r3
// P1, Opus r3 P2-1): a reconnecting listener's answer ends the hold only once
// Scale has returned, so a job it offers has passed AcquireJobs and is demand
// before dvitest can take the slot; the 5 s credit of an open poll counts
// only while the SDK's request is at GitHub, never in its retry delay, and
// only for the capacity-bearing message GET, never for the session refresh
// a 401 makes on the same context (Codex r4 P2-2).

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/google/uuid"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/poll"
)

type lockedClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *lockedClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *lockedClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func tryClaim(b *capacity.Broker) string {
	l, busy := b.TryAcquire()
	if l != nil {
		l.Release()
		return "granted"
	}
	return "busy " + string(busy)
}

// A slot frees while the set's listener reconnects (60 s, past hold-seconds
// 20). Its first poll is answered with a job: a claim during the acquire RPC
// is busy ci-waiting, and so is one once Scale returned (the job's demand or
// its runner has the slot; limit 1). Control: an idle answer ends the hold
// once Scale returned.
func TestAReconnectsJobBarsDVitestThroughItsAcquire(t *testing.T) {
	for _, job := range []bool{true, false} {
		t.Run(fmt.Sprintf("job=%v", job), func(t *testing.T) {
			f := newSeqFixture(t, 1, 1)
			hold, most := 20, 120
			f.seq.cfg.Slots.HoldSeconds, f.seq.cfg.Slots.HoldMaxSeconds = &hold, &most
			clk := &lockedClock{t: time.Unix(1_000_000, 0)}
			brokers := make(chan *capacity.Broker, 1)
			services := f.seq.services
			f.seq.services = func(b *capacity.Broker, ph *poolHealth) (managerDeps, func(), error) {
				b.SetClock(clk.now)
				b.Reserve().Release() // a slot frees while the listener reconnects
				brokers <- b
				return services(b, ph)
			}
			f.gh.messages = make(chan *scaleset.RunnerScaleSetMessage, 1)
			during, after := make(chan string, 1), make(chan string, 1)
			_, stop := f.run(t)
			defer func() { _ = stop() }()
			b := <-brokers
			f.gh.mu.Lock()
			f.gh.onAcquire = func() { during <- tryClaim(b) }
			f.gh.onDelete = func() {
				select {
				case after <- tryClaim(b):
				default:
				}
			}
			f.gh.mu.Unlock()
			clk.advance(60 * time.Second)
			if got := tryClaim(b); got != "busy ci-waiting" {
				t.Fatalf("control: the set has not polled since the release: %q, want busy ci-waiting", got)
			}
			msg := &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: &scaleset.RunnerScaleSetStatistic{}}
			if job {
				msg.Statistics = &scaleset.RunnerScaleSetStatistic{TotalAvailableJobs: 1, TotalAssignedJobs: 1}
				msg.JobAvailableMessages = []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 7}}}
			}
			f.gh.messages <- msg
			if job {
				if got := waitFor(t, during, "the acquire RPC"); got != "busy ci-waiting" {
					t.Fatalf("a claim during the acquire RPC: %q, want busy ci-waiting", got)
				}
			}
			got := waitFor(t, after, "Scale's return")
			if job && got == "granted" {
				t.Fatalf("a claim once the job was acquired: %q, want busy", got)
			}
			if !job && got != "granted" {
				t.Fatalf("control: an idle answer, applied, ends the hold: %q, want granted", got)
			}
		})
	}
}

func waitFor(t *testing.T, ch <-chan string, what string) string {
	t.Helper()
	select {
	case s := <-ch:
		return s
	case <-time.After(5 * time.Second):
		t.Fatalf("no claim at %s", what)
		return ""
	}
}

// watchSpy forwards to the set's allocator and records what it heard.
type watchSpy struct {
	a      *capacity.Allocator
	mu     sync.Mutex
	events []string
}

func (w *watchSpy) add(e string)         { w.mu.Lock(); w.events = append(w.events, e); w.mu.Unlock() }
func (w *watchSpy) PollOpen(read uint64) { w.add("open"); w.a.PollOpen(read) }
func (w *watchSpy) PollOnWire(open bool) {
	w.add(map[bool]string{true: "wire", false: "unwire"}[open])
	w.a.PollOnWire(open)
}
func (w *watchSpy) PollClosed(ok bool) { w.add("closed"); w.a.PollClosed(ok) }
func (w *watchSpy) count(e string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, x := range w.events {
		if x == e {
			n++
		}
	}
	return n
}

func fakeJWT() string {
	enc := func(v any) string { b, _ := json.Marshal(v); return base64.RawURLEncoding.EncodeToString(b) }
	now := time.Now().Unix()
	return enc(map[string]string{"alg": "HS256", "typ": "JWT"}) + "." + enc(map[string]any{"iat": now - 60, "exp": now + 3600, "iss": "1"}) + ".c2ln"
}

// fakeActions serves what a session needs: registration, the admin
// connection, the session, and a message queue the test answers; refresh,
// when given, answers the session's refresh (PATCH).
func fakeActions(t *testing.T, queue http.HandlerFunc, refresh ...http.HandlerFunc) *httptest.Server {
	token := fakeJWT()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/runners/registration-token"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"token"}`))
		case strings.HasSuffix(r.URL.Path, "/actions/runner-registration"):
			_, _ = fmt.Fprintf(w, `{"url":%q,"token":%q}`, srv.URL+"/tenant/1/", token)
		case strings.HasPrefix(r.URL.Path, "/queue"):
			queue(w, r)
		case strings.Contains(r.URL.Path, "/sessions") && r.Method == http.MethodPost:
			_ = json.NewEncoder(w).Encode(scaleset.RunnerScaleSetSession{
				SessionID: uuid.New(), OwnerName: "o", RunnerScaleSet: &scaleset.RunnerScaleSet{ID: 1, Name: "gate"},
				MessageQueueURL: srv.URL + "/queue", MessageQueueAccessToken: token, Statistics: &scaleset.RunnerScaleSetStatistic{},
			})
		case strings.Contains(r.URL.Path, "/sessions") && r.Method == http.MethodPatch && len(refresh) > 0:
			refresh[0](w, r)
			_ = json.NewEncoder(w).Encode(scaleset.RunnerScaleSetSession{
				SessionID: uuid.New(), OwnerName: "o", RunnerScaleSet: &scaleset.RunnerScaleSet{ID: 1, Name: "gate"},
				MessageQueueURL: srv.URL + "/queue", MessageQueueAccessToken: token, Statistics: &scaleset.RunnerScaleSetStatistic{},
			})
		case strings.Contains(r.URL.Path, "/sessions") && r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

type nopScaler struct{}

func (nopScaler) Scale(context.Context, *scaleset.RunnerScaleSetMessage) error { return nil }

// Through the real SDK session that openSession builds: a healthy listener,
// whose poll is at GitHub, ends the hold at hold-seconds (20 s). Then a 503
// puts the SDK in its retry delay (Retry-After 1 h): a slot freed then is
// held past hold-seconds although the poll is open and carries it.
func TestTheHoldCountsTheSDKsRequestOnlyWhileItIsAtGitHub(t *testing.T) {
	clk := &lockedClock{t: time.Unix(1_000_000, 0)}
	b := capacity.NewBroker(1)
	b.SetClock(clk.now)
	b.SetHold(20*time.Second, 120*time.Second)
	ci := b.Register("gate", 0)
	ci.SetDemand(0)
	b.Reserve().Release()

	arrived, answer := make(chan int, 4), make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(answer) }) }
	var mu sync.Mutex
	polls := 0
	srv := fakeActions(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		polls++
		n := polls
		mu.Unlock()
		arrived <- n
		if n > 1 {
			<-r.Context().Done() // a re-poll would hide the retry delay
			return
		}
		<-answer
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	defer release()
	c, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{GitHubConfigURL: srv.URL + "/o", PersonalAccessToken: "t"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess, err := realSetClient{c}.openSession(ctx, 1, "o")
	if err != nil {
		t.Fatal(err)
	}
	changes := make(chan struct{}, 1)
	b.OnChange(func() {
		select {
		case changes <- struct{}{}:
		default:
		}
	})
	spy := &watchSpy{a: ci}
	l := &poll.Loop{Client: sess, Scaler: nopScaler{}, Advertised: func() (int, uint64) { return ci.AdvertisedFrom(zeroOwn, 1) },
		Changes: changes, Watch: spy, Logger: slog.New(slog.DiscardHandler)}
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	defer func() { cancel(); release(); <-done }()

	if n := <-arrived; n != 1 {
		t.Fatalf("poll %d", n)
	}
	eventually(t, 2*time.Second, func() bool { return spy.count("wire") == 1 }, "the poll's request is at GitHub: the watch must hear it")
	holding := func() bool { return !b.Snapshot().HoldUntil.IsZero() }
	clk.advance(19 * time.Second)
	if !holding() {
		t.Fatal("control: inside hold-seconds: held")
	}
	clk.advance(time.Second)
	if holding() {
		t.Fatal("a healthy listener (its poll at GitHub since the release) ends the hold at 20 s")
	}

	release() // 503, Retry-After 1 h: the SDK waits inside GetMessage
	eventually(t, 2*time.Second, func() bool { return spy.count("unwire") == 1 }, "the answer came back: the watch must hear the request left GitHub")
	opens := spy.count("open")
	b.Reserve().Release() // a slot frees in the retry delay
	eventually(t, 3*time.Second, func() bool { return spy.count("open") > opens }, "the open poll is re-affirmed with the freed slot")
	clk.advance(25 * time.Second)
	if !holding() {
		t.Fatal("the poll is open but in the SDK's retry delay, not at GitHub: held past hold-seconds")
	}
	clk.advance(95 * time.Second)
	if holding() {
		t.Fatal("control: the cap ends it")
	}
	mu.Lock()
	defer mu.Unlock()
	if polls != 1 || !slices.Contains(spy.events, "wire") {
		t.Fatalf("polls %d events %q: want one poll, in its retry delay", polls, spy.events)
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

// Through the real SDK session: the first poll is answered 401, and the SDK
// refreshes the session (PATCH) on the poll's own context. A slow refresh
// earns no credit: a claim 25 s after the release, past hold-seconds, is
// busy ci-waiting. Control: once the refresh answers, the capacity poll it
// sends earns the credit 5 s after it is at GitHub.
func TestASessionRefreshEarnsNoHoldCredit(t *testing.T) {
	clk := &lockedClock{t: time.Unix(1_000_000, 0)}
	b := capacity.NewBroker(1)
	b.SetClock(clk.now)
	b.SetHold(20*time.Second, 120*time.Second)
	ci := b.Register("gate", 0)
	ci.SetDemand(0)
	b.Reserve().Release()

	polled, refreshing, refreshed := make(chan int, 4), make(chan struct{}, 1), make(chan struct{})
	var once sync.Once
	answer := func() { once.Do(func() { close(refreshed) }) }
	defer answer()
	var mu sync.Mutex
	polls := 0
	srv := fakeActions(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		polls++
		n := polls
		mu.Unlock()
		polled <- n
		if n == 1 {
			w.WriteHeader(http.StatusUnauthorized) // the queue token expired
			return
		}
		<-r.Context().Done()
	}, func(http.ResponseWriter, *http.Request) {
		refreshing <- struct{}{}
		<-refreshed
	})
	c, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{GitHubConfigURL: srv.URL + "/o", PersonalAccessToken: "t"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess, err := realSetClient{c}.openSession(ctx, 1, "o")
	if err != nil {
		t.Fatal(err)
	}
	spy := &watchSpy{a: ci}
	l := &poll.Loop{Client: sess, Scaler: nopScaler{}, Advertised: func() (int, uint64) { return ci.AdvertisedFrom(zeroOwn, 1) },
		Watch: spy, Logger: slog.New(slog.DiscardHandler)}
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	defer func() { cancel(); answer(); <-done }()

	if n := <-polled; n != 1 {
		t.Fatalf("poll %d", n)
	}
	select {
	case <-refreshing:
	case <-time.After(5 * time.Second):
		t.Fatal("the SDK did not refresh the session after a 401")
	}
	time.Sleep(100 * time.Millisecond) // the refresh's request is written
	clk.advance(25 * time.Second)
	if got := tryClaim(b); got != "busy ci-waiting" {
		t.Fatalf("a claim during the session refresh got %q, want busy ci-waiting: only the capacity poll earns credit (events %q)", got, spy.events)
	}

	answer()
	if n := <-polled; n != 2 {
		t.Fatalf("poll %d", n)
	}
	eventually(t, 2*time.Second, func() bool { return spy.count("wire") == 2 }, "control: the capacity poll after the refresh is at GitHub: the watch must hear it")
	clk.advance(4 * time.Second)
	if got := tryClaim(b); got != "busy ci-waiting" {
		t.Fatalf("control: 4 s after the capacity poll is at GitHub: held, got %q", got)
	}
	clk.advance(time.Second)
	if got := tryClaim(b); got != "granted" {
		t.Fatalf("control: the capacity poll has been at GitHub 5 s: the hold ends, got %q", got)
	}
}
