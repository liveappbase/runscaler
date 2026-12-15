package main

// Pins that the session openSession builds sends its acquisition requests
// through the drain's admission gate (Codex r6 P2-1): with the gate closed,
// AcquireJobs sends no request and fails with controller.ErrDraining.
// Control: with it open, the request reaches GitHub.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/actions/scaleset"
	"github.com/google/uuid"

	"github.com/ysya/runscaler/internal/controller"
)

func TestOpenSessionAcquiresThroughTheAdmissionGate(t *testing.T) {
	for _, closed := range []bool{true, false} {
		t.Run(fmt.Sprintf("closed=%v", closed), func(t *testing.T) {
			var acquires atomic.Int64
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
					acquires.Add(1)
					var ids []int64
					_ = json.NewDecoder(r.Body).Decode(&ids)
					_ = json.NewEncoder(w).Encode(map[string]any{"count": len(ids), "value": ids})
				case strings.Contains(r.URL.Path, "/sessions") && r.Method == http.MethodPost:
					_ = json.NewEncoder(w).Encode(scaleset.RunnerScaleSetSession{
						SessionID: uuid.New(), OwnerName: "o", RunnerScaleSet: &scaleset.RunnerScaleSet{ID: 1, Name: "gate"},
						MessageQueueURL: srv.URL + "/queue", MessageQueueAccessToken: token, Statistics: &scaleset.RunnerScaleSetStatistic{},
					})
				case strings.Contains(r.URL.Path, "/sessions") && r.Method == http.MethodDelete:
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()
			c, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{GitHubConfigURL: srv.URL + "/o", PersonalAccessToken: "t"})
			if err != nil {
				t.Fatal(err)
			}
			sess, err := realSetClient{c}.openSession(context.Background(), 1, "o")
			if err != nil {
				t.Fatal(err)
			}
			ctx := controller.WithAdmission(context.Background(), func() bool { return closed })
			got, err := sess.AcquireJobs(ctx, []int64{9})
			if closed {
				if !errors.Is(err, controller.ErrDraining) {
					t.Errorf("AcquireJobs() = %v, %v; want controller.ErrDraining", got, err)
				}
				if n := acquires.Load(); n != 0 {
					t.Errorf("acquisition requests at GitHub %d, want 0: the gate is closed", n)
				}
				return
			}
			if err != nil || len(got) != 1 || acquires.Load() != 1 {
				t.Errorf("control: AcquireJobs() = %v, %v with %d requests; want [9], one request", got, err, acquires.Load())
			}
		})
	}
}
