package controller

// Pins that a drain closes admission to AcquireJobs from the moment it
// starts (Codex r5 P2): a message whose handling began before the drain
// sends no acquisition request once the drain has started, not even an SDK
// retry of one already sent, and its completion still applies. Another
// runner stays busy, so the drain does not end meanwhile. The requests are
// counted at a fake GitHub behind the real SDK session, built as production
// builds it (behind AdmissionClient); the drain's cancel is held pending, so
// the cells do not lean on when another goroutine runs it (Opus r7 P3-1).

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"
	"github.com/google/uuid"

	"github.com/ysya/runscaler/internal/metrics"
)

// mixedOffer offers job 501 and completes job 500 on runner-abc.
func mixedOffer() *scaleset.RunnerScaleSetMessage {
	return &scaleset.RunnerScaleSetMessage{
		MessageID:            5,
		Statistics:           stats(1),
		JobAvailableMessages: jobs(501),
		JobCompletedMessages: []*scaleset.JobCompleted{{
			JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 500, JobID: "job-500"},
			RunnerName:     "runner-abc",
			Result:         "succeeded",
		}},
	}
}

// twoBusyRunners gives s runner-abc (job 500, which the message completes)
// and runner-other, whose job keeps the drain open.
func twoBusyRunners(s *ScaleSetController) {
	s.instances.addIdle("runner-abc", "instance-abc")
	s.instances.markBusy("runner-abc", jobRef{id: "job-500"})
	s.instances.addIdle("runner-other", "instance-other")
	s.instances.markBusy("runner-other", jobRef{id: "job-600"})
}

// startDrain starts s's drain and waits until it has begun; the returned
// func ends it.
func startDrain(t *testing.T, s *ScaleSetController) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Drain(ctx) }()
	waitFor(t, s.Draining, "the drain did not start")
	return func() { cancel(); <-done }
}

func assertCompleted(t *testing.T, s *ScaleSetController, recorder *metrics.Recorder) {
	t.Helper()
	if phase, ok := s.instances.phase("runner-abc"); ok && phase != instanceRemoving {
		t.Errorf("runner-abc phase %v, want removing: the completion applies", phase)
	}
	if got := recorder.Snapshot().JobsCompleted; got != 1 {
		t.Errorf("jobs completed %d, want 1", got)
	}
}

// The drain starts while the message is applied (after its completion,
// before its acquire): no AcquireJobs call. Control: no drain, one call.
func TestADrainThatStartsWhileAMessageIsAppliedStopsItsAcquire(t *testing.T) {
	for _, drain := range []bool{true, false} {
		t.Run(map[bool]string{true: "drain", false: "no drain"}[drain], func(t *testing.T) {
			h, s, acq, recorder := newTestMessageHandler(t, 0, 5)
			twoBusyRunners(s)
			if err := h.Scale(context.Background(), initialMessage(2)); err != nil {
				t.Fatal(err)
			}
			if drain {
				var stop func()
				s.afterMarkDone = func() { stop = startDrain(t, s) }
				defer func() {
					if stop != nil {
						stop()
					}
				}()
			}
			if err := h.Scale(context.Background(), mixedOffer()); err != nil {
				t.Fatalf("Scale() = %v, want nil: the message is handled and acked", err)
			}
			if drain && len(acq.calls) != 0 {
				t.Errorf("AcquireJobs calls %v after the drain started, want none", acq.calls)
			}
			if !drain && len(acq.calls) != 1 {
				t.Errorf("control: AcquireJobs calls %v, want one", acq.calls)
			}
			assertCompleted(t, s, recorder)
		})
	}
}

func fakeJWT() string {
	enc := func(v any) string { b, _ := json.Marshal(v); return base64.RawURLEncoding.EncodeToString(b) }
	now := time.Now().Unix()
	return enc(map[string]string{"alg": "HS256", "typ": "JWT"}) + "." + enc(map[string]any{"iat": now - 60, "exp": now + 3600, "iss": "1"}) + ".c2ln"
}

// fakeGitHub serves what a real SDK session needs and hands each
// acquirejobs request to acquire.
func fakeGitHub(t *testing.T, acquire http.HandlerFunc) *httptest.Server {
	token := fakeJWT()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/runners/registration-token"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"token"}`))
		case strings.HasSuffix(r.URL.Path, "/actions/runner-registration"):
			_, _ = fmt.Fprintf(w, `{"url":%q,"token":%q}`, srv.URL+"/tenant/1/", token)
		case strings.HasSuffix(r.URL.Path, "/acquirejobs"):
			acquire(w, r)
		case strings.Contains(r.URL.Path, "/sessions") && r.Method == http.MethodPost:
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

// productionSession is a real SDK session behind AdmissionClient, as
// openSession builds it.
func productionSession(t *testing.T, srv *httptest.Server) *scaleset.MessageSessionClient {
	t.Helper()
	return gatedSession(t, srv.URL, AdmissionClient(scaleset.NewHTTPClient(scaleset.HTTPClientConfig{})))
}

func grantAll(w http.ResponseWriter, r *http.Request) {
	var ids []int64
	_ = json.NewDecoder(r.Body).Decode(&ids)
	_ = json.NewEncoder(w).Encode(map[string]any{"count": len(ids), "value": ids})
}

// pausedAcquirer holds each AcquireJobs call before it reaches the SDK: the
// window between the handler's last look at the drain and the request.
type pausedAcquirer struct {
	next    JobAcquirer
	paused  chan struct{}
	resume  chan struct{}
	results chan []int64
}

func (p *pausedAcquirer) AcquireJobs(ctx context.Context, ids []int64) ([]int64, error) {
	p.paused <- struct{}{}
	<-p.resume
	got, err := p.next.AcquireJobs(ctx, ids)
	p.results <- got
	return got, err
}

// Through the real SDK: the drain starts while the acquire is held just
// before the SDK sends it, or while its first request is at GitHub (which
// answers 503, Retry-After 1 s, so the SDK would retry). No request is sent
// after the drain started; the completion applies and the message is acked.
// Control: with no drain, the request (and its retry) reach GitHub.
func TestADrainStopsTheAcquireRequestAndItsRetry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		where string // "before": held before the SDK; "in flight": the first request at GitHub
		drain bool
		want  int64 // acquisition requests at GitHub
	}{
		{"held before the request, drain", "before", true, 0},
		{"held before the request, no drain", "before", false, 1},
		{"first request in flight, drain", "in flight", true, 1},
		{"first request in flight, no drain", "in flight", false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int64
			arrived, answer := make(chan struct{}, 4), make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(answer) }) }
			defer release()
			srv := fakeGitHub(t, func(w http.ResponseWriter, r *http.Request) {
				n := requests.Add(1)
				if tc.where == "in flight" && n == 1 {
					arrived <- struct{}{}
					<-answer
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				grantAll(w, r)
			})
			sess := productionSession(t, srv)
			var acquirer JobAcquirer = sess
			var held *pausedAcquirer
			if tc.where == "before" {
				held = &pausedAcquirer{next: sess, paused: make(chan struct{}, 1), resume: make(chan struct{}), results: make(chan []int64, 1)}
				acquirer = held
			}
			s, _, _ := newTestController(t, 0, 5)
			recorder := &metrics.Recorder{}
			h := NewMessageHandler(acquirer, s, recorder, slog.New(slog.DiscardHandler))
			twoBusyRunners(s)
			if err := h.Scale(context.Background(), initialMessage(2)); err != nil {
				t.Fatal(err)
			}

			scaled := make(chan error, 1)
			go func() { scaled <- h.Scale(context.Background(), mixedOffer()) }()
			wait := held.waitPaused
			if tc.where == "in flight" {
				wait = func(t *testing.T) { waitArrived(t, arrived) }
			}
			wait(t)
			if tc.drain {
				// The drain's cancel of the RPC context is held pending
				// until Scale returned: only the admission gate stops the
				// request, as in production, whenever that cancel runs.
				letCancel := make(chan struct{})
				defer close(letCancel)
				s.beforeDrainCancel = func() { <-letCancel }
				defer startDrain(t, s)()
			}
			if held != nil {
				close(held.resume)
			}
			release()
			var err error
			select {
			case err = <-scaled:
			case <-time.After(10 * time.Second):
				t.Fatal("Scale did not return")
			}
			if got := requests.Load(); got != tc.want {
				t.Errorf("acquisition requests at GitHub %d, want %d", got, tc.want)
			}
			if tc.drain && err != nil {
				t.Errorf("Scale() = %v, want nil: a draining set acks the message", err)
			}
			if tc.drain && tc.where == "in flight" {
				s.desiredMu.Lock()
				_, kept := s.acquired[501]
				s.desiredMu.Unlock()
				if !kept {
					t.Error("job 501 is not demand: GitHub may have assigned it before the drain stopped the request")
				}
			}
			if !tc.drain {
				if err != nil {
					t.Errorf("control: Scale() = %v", err)
				}
				if s.Draining() {
					t.Error("control: draining")
				}
			}
			if held != nil && !tc.drain {
				if got := <-held.results; !reflect.DeepEqual(got, []int64{501}) {
					t.Errorf("control: acquired %v, want [501]", got)
				}
			}
			assertCompleted(t, s, recorder)
		})
	}
}

func (p *pausedAcquirer) waitPaused(t *testing.T) {
	t.Helper()
	select {
	case <-p.paused:
	case <-time.After(5 * time.Second):
		t.Fatal("the acquire was not reached")
	}
}

func waitArrived(t *testing.T, arrived <-chan struct{}) {
	t.Helper()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("no acquisition request reached GitHub")
	}
}
