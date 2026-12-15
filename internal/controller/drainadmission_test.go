package controller

// Pins that the drain closes admission to AcquireJobs synchronously, at the
// HTTP client, not through a context cancel another goroutine runs later
// (Codex r6 P2-1): the cancel is held pending here, the window that cancel
// alone leaves open. A request held just before the admission check when
// the drain starts, or an SDK retry after it, never reaches GitHub; the
// message's completion applies, it is acked, and the other busy runner
// keeps its job. Control: with no drain the request (and its retry) go out.

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/metrics"
)

// heldClient holds the first acquisition request before it reaches next.
type heldClient struct {
	next    scaleset.HTTPClient
	paused  chan struct{}
	resume  chan struct{}
	holding atomic.Bool
}

func (c *heldClient) Do(req *http.Request) (*http.Response, error) {
	if c.holding.CompareAndSwap(true, false) {
		c.paused <- struct{}{}
		<-c.resume
	}
	return c.next.Do(req)
}

func gatedSession(t *testing.T, srv string, client scaleset.HTTPClient) *scaleset.MessageSessionClient {
	t.Helper()
	c, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{GitHubConfigURL: srv + "/o", PersonalAccessToken: "t"})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := c.MessageSessionClient(context.Background(), 1, "o", scaleset.WithHTTPClient(client))
	if err != nil {
		t.Fatal(err)
	}
	return sess
}

func TestTheDrainClosesAdmissionBeforeItsCancelRuns(t *testing.T) {
	for _, tc := range []struct {
		name  string
		where string // "before": held before the admission check; "retry": the first request at GitHub
		drain bool
		want  int64 // acquisition requests at GitHub
	}{
		{"held before the request, drain", "before", true, 0},
		{"held before the request, no drain", "before", false, 1},
		{"retry after the drain started", "retry", true, 1},
		{"retry, no drain", "retry", false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int64
			arrived, answer := make(chan struct{}, 4), make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(answer) }) }
			defer release()
			srv := fakeGitHub(t, func(w http.ResponseWriter, r *http.Request) {
				n := requests.Add(1)
				if tc.where == "retry" && n == 1 {
					arrived <- struct{}{}
					<-answer
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				grantAll(w, r)
			})
			held := &heldClient{next: AdmissionClient(scaleset.NewHTTPClient(scaleset.HTTPClientConfig{})), paused: make(chan struct{}, 1), resume: make(chan struct{})}
			sess := gatedSession(t, srv.URL, held)
			held.holding.Store(tc.where == "before")

			s, _, _ := newTestController(t, 0, 5)
			// The drain's cancel of the RPC context is held pending.
			cancelPending, letCancel := make(chan struct{}, 1), make(chan struct{})
			var letOnce sync.Once
			unblock := func() { letOnce.Do(func() { close(letCancel) }) }
			defer unblock()
			s.beforeDrainCancel = func() { cancelPending <- struct{}{}; <-letCancel }
			recorder := &metrics.Recorder{}
			h := NewMessageHandler(sess, s, recorder, slog.New(slog.DiscardHandler))
			twoBusyRunners(s)
			if err := h.Scale(context.Background(), initialMessage(2)); err != nil {
				t.Fatal(err)
			}

			scaled := make(chan error, 1)
			go func() { scaled <- h.Scale(context.Background(), mixedOffer()) }()
			if tc.where == "before" {
				held.waitPaused(t)
			} else {
				waitArrived(t, arrived)
			}
			if tc.drain {
				defer startDrain(t, s)()
				select {
				case <-cancelPending:
				case <-time.After(5 * time.Second):
					t.Fatal("the drain's cancel did not start")
				}
			}
			if tc.where == "before" {
				close(held.resume)
			}
			release()
			var err error
			select {
			case err = <-scaled:
			case <-time.After(10 * time.Second):
				t.Fatal("Scale did not return")
			}
			unblock()
			if got := requests.Load(); got != tc.want {
				t.Errorf("acquisition requests at GitHub %d, want %d", got, tc.want)
			}
			if err != nil {
				t.Errorf("Scale() = %v, want nil: the message is handled and acked", err)
			}
			if tc.drain {
				s.desiredMu.Lock()
				_, kept := s.acquired[501]
				s.desiredMu.Unlock()
				// Kept only when a request reached GitHub, which may have
				// assigned the job before the drain refused the retry.
				if wantKept := tc.want > 0; kept != wantKept {
					t.Errorf("job 501 demand %v, want %v", kept, wantKept)
				}
			}
			if phase, ok := s.instances.phase("runner-other"); !ok || phase != instanceBusy {
				t.Errorf("runner-other phase %v (present %v), want busy: its job keeps running", phase, ok)
			}
			assertCompleted(t, s, recorder)
			if !tc.drain && s.Draining() {
				t.Error("control: draining")
			}
		})
	}
}

func (c *heldClient) waitPaused(t *testing.T) {
	t.Helper()
	select {
	case <-c.paused:
	case <-time.After(5 * time.Second):
		t.Fatal("the acquire request was not reached")
	}
}
