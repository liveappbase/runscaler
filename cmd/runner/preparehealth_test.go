package main

// Pins health during the image preparation (Codex r3 P2-3): with health
// configured, the health server is up before any image pull; a pull that
// fails and is retried makes /readyz 503 and /healthz degraded, naming the
// set, the step and the last error (which names the image), while the slot
// socket keeps answering; a pull that then succeeds clears it.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/health"
	"github.com/ysya/runscaler/internal/provider"
)

func TestAFailingImagePullShowsInHealth(t *testing.T) {
	f := newSeqFixture(t, 2, 2)
	var failing atomic.Bool
	failing.Store(true)
	var pulls atomic.Int32
	stateAtPull := make(chan string, 64)
	pullers := imagePullers{
		docker: func(_ context.Context, ss config.ScaleSetConfig) error {
			pulls.Add(1)
			select {
			case stateAtPull <- f.ask("state"):
			default:
			}
			if failing.Load() {
				return fmt.Errorf("failed to pull runner image %s: registry unreachable", ss.RunnerImage)
			}
			return nil
		},
		tart:   func(context.Context, config.ScaleSetConfig) error { return errors.New("no Tart set here") },
		detect: func(context.Context, string, string) (provider.TartGuest, error) { return provider.TartGuestMacOS, nil },
	}
	rt := f.seq.runtimes[0]
	rt.config.RunnerImage = "ghcr.io/example/runner:latest"
	f.seq.prepare = imagePrepare([]config.ScaleSetConfig{rt.config}, f.seq.runtimes, pullers, f.seq.logger)

	addr := make(chan string, 1)
	var hs *health.HealthServer
	f.seq.health = func(*capacity.Broker, *poolHealth) (*health.HealthServer, func(), error) {
		hs = health.NewHealthServer(0, "test", slog.New(slog.DiscardHandler))
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, func() {}, err
		}
		go func() { _ = hs.Serve(ln) }()
		addr <- ln.Addr().String()
		return hs, func() { _ = hs.Shutdown(context.Background()) }, nil
	}
	// The registration (whose own success also clears its set's entry)
	// waits until the test has read healthz after the successful pull.
	registering, registered := make(chan struct{}), make(chan struct{})
	var once sync.Once
	register := func() { once.Do(func() { close(registered) }) }
	f.gh.onEnsure = func(context.Context) {
		select {
		case registering <- struct{}{}:
			<-registered
		default:
		}
	}
	inner := f.seq.deps
	f.seq.deps = func(d managerDeps) managerDeps { d = inner(d); d.health = hs; return d }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.seq.start(ctx) }()
	defer func() { register(); cancel(); <-done }()

	var base string
	select {
	case a := <-addr:
		base = "http://" + a
	case err := <-done:
		t.Fatalf("the start ended: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no health server while the image pull is retried: it must be up before the pull")
	}
	get := func(path string) (int, string) {
		resp, err := http.Get(base + path)
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	wait := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				_, body := get("/healthz")
				t.Fatalf("%s; healthz %s", what, body)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	wait("healthz must name the set, the step and the error while the pull is retried", func() bool {
		_, body := get("/healthz")
		return pulls.Load() >= 2 &&
			strings.Contains(body, `"setup_failures":[{"scale_set":"gate","step":"prepare the runner images","last_error":"failed to pull runner image ghcr.io/example/runner:latest: registry unreachable"}]`) &&
			strings.Contains(body, `"status":"degraded"`)
	})
	if code, _ := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("readyz %d while the pull is retried, want 503", code)
	}
	if s := <-stateAtPull; s != "0 0 0 2" {
		t.Fatalf("state at a failing pull %q: the slot socket must answer", s)
	}
	failing.Store(false)
	select {
	case <-registering:
	case <-time.After(5 * time.Second):
		t.Fatal("the pull succeeded but no registration followed")
	}
	if _, body := get("/healthz"); strings.Contains(body, "setup_failures") {
		t.Fatalf("control: the pull succeeded, before any registration: healthz %s, want the failure cleared", body)
	}
	register()
	wait("control: once the pull succeeds the failure clears and the set goes ready", func() bool {
		code, _ := get("/readyz")
		_, body := get("/healthz")
		return code == http.StatusOK && !strings.Contains(body, "setup_failures")
	})
}
