package provider

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A drain cancels the start context (the controller's work context). Once the
// runner has been launched it may hold a session with GitHub, and GitHub may
// already have assigned it a job, so a cancelled start must hand the VM to the
// controller instead of deleting it: the controller asks GitHub to remove the
// runner and keeps it when GitHub says it holds a job. A cancel before the
// launch still deletes the VM. Each test cancels from inside the fake, when a
// named command runs, so no timer decides the outcome.

// cancelOnRunner answers like runBlocksCommandRunner (tart run blocks until its
// own context ends) and cancels the start context the first time a command
// containing trigger runs. That call then returns err when err is set.
type cancelOnRunner struct {
	*mockCommandRunner
	trigger string
	cancel  context.CancelFunc
	err     error
	fired   atomic.Bool
}

func (r *cancelOnRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if name == "tart" && len(args) > 0 && args[0] == "run" {
		return runBlocksCommandRunner{r.mockCommandRunner, nil}.Run(ctx, name, args...)
	}
	out, err := r.mockCommandRunner.Run(ctx, name, args...)
	key := name + " " + strings.Join(args, " ")
	if strings.Contains(key, r.trigger) && r.fired.CompareAndSwap(false, true) {
		r.cancel()
		if r.err != nil {
			return nil, r.err
		}
	}
	return out, err
}

func (r *cancelOnRunner) RunStreaming(ctx context.Context, name string, args ...string) error {
	_, err := r.Run(ctx, name, args...)
	return err
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

const (
	launchCmd   = " sh -c JIT=$(cat "         // the runner launch (runnerStartCmd)
	jitWriteCmd = " sh -c umask 077; printf " // the JIT config write, before the launch
	readyGrep   = " grep -q " + readyMarker + " /tmp/runner.log"
)

// newCancelProvider returns a provider whose start context is cancelled when
// trigger runs. Readiness waits are an hour long, so only the cancel can end
// them within the test.
func newCancelProvider(trigger string, triggerErr error) (*TartProvider, *mockCommandRunner, context.Context, *syncBuffer) {
	cmd := &mockCommandRunner{results: map[string]cmdResult{
		"tart clone": {}, "tart exec": {}, "tart stop": {}, "tart delete": {},
	}}
	p := newTestTartProvider(cmd)
	p.runnerListenTimeout = time.Hour
	p.runnerSettle = time.Hour
	logs := &syncBuffer{}
	p.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx, cancel := context.WithCancel(context.Background())
	p.cmd = &cancelOnRunner{mockCommandRunner: cmd, trigger: trigger, cancel: cancel, err: triggerErr}
	return p, cmd, ctx, logs
}

func startWithin(t *testing.T, p *TartProvider, ctx context.Context) (string, error) {
	t.Helper()
	type result struct {
		id  string
		err error
	}
	done := make(chan result, 1)
	go func() {
		id, err := p.StartInstance(ctx, "runner-abc", "jit")
		done <- result{id, err}
	}()
	select {
	case r := <-done:
		return r.id, r.err
	case <-time.After(5 * time.Second):
		t.Fatal("StartInstance() did not return after its context was cancelled")
		return "", nil
	}
}

func slotHeld(p *TartProvider, slot tartSlot) bool {
	p.coordinator.mu.Lock()
	defer p.coordinator.mu.Unlock()
	current, ok := p.coordinator.used[slot.index]
	return ok && current == slot
}

// assertHandedOver checks a cancelled start kept its launched VM running and
// tracked, then that RemoveInstance ends it and frees its host slot.
func assertHandedOver(t *testing.T, p *TartProvider, cmd *mockCommandRunner, id string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("StartInstance() error = %v, want the launched VM handed to the controller", err)
	}
	if n := cmd.callCount("tart exec " + id + launchCmd); n != 1 {
		t.Fatalf("runner launches = %d, want 1 (the test must reach the launch)", n)
	}
	if n := cmd.callCount("tart stop " + id); n != 0 {
		t.Fatalf("tart stop calls = %d, want 0: the drain deleted a VM whose runner was launched", n)
	}
	if n := cmd.callCount("tart delete " + id); n != 0 {
		t.Fatalf("tart delete calls = %d, want 0: the drain deleted a VM whose runner was launched", n)
	}
	vm, ok := p.activeVMs.Load(id)
	if !ok {
		t.Fatalf("instance %s is not tracked; RemoveInstance could not end it", id)
	}
	if vmDoneWithin(t, p, id, 100*time.Millisecond) {
		t.Fatal("tart run ended although the VM was handed over")
	}
	if !slotHeld(p, vm.slot) {
		t.Fatal("the handed-over VM no longer holds its host slot")
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatalf("RemoveInstance() error: %v", err)
	}
	select {
	case <-vm.done:
	case <-time.After(2 * time.Second):
		t.Fatal("tart run still running after RemoveInstance")
	}
	if slotHeld(p, vm.slot) {
		t.Fatal("RemoveInstance did not free the handed-over VM's host slot")
	}
}

// P1: the drain comes while the provider polls for "Listening for Jobs". The
// runner may already hold its session; our poll has not seen the line yet.
func TestTartProvider_CancelWhileWaitingForListening_HandsVMOver(t *testing.T) {
	p, cmd, ctx, _ := newCancelProvider(readyGrep, errors.New("exit status 1"))
	id, err := startWithin(t, p, ctx)
	if id != "runner-abc" && err == nil {
		t.Fatalf("id = %q, want runner-abc", id)
	}
	assertHandedOver(t, p, cmd, "runner-abc", err)
}

// P2: the drain comes in the settle wait, after "Listening for Jobs".
func TestTartProvider_CancelInSettle_HandsVMOver(t *testing.T) {
	p, cmd, ctx, _ := newCancelProvider(readyGrep, nil)
	id, err := startWithin(t, p, ctx)
	if id != "runner-abc" && err == nil {
		t.Fatalf("id = %q, want runner-abc", id)
	}
	assertHandedOver(t, p, cmd, "runner-abc", err)
}

// P3: the same on a VM taken from the warm pool. The instance is the pool VM,
// named by the pool, not by the runner.
func TestTartProvider_WarmCancelInSettle_HandsVMOver(t *testing.T) {
	p, cmd, ctx, logs := newCancelProvider(readyGrep, nil)
	p.poolSize = 1
	p.StartPool(context.Background())
	defer p.Shutdown(context.Background())

	id, err := startWithin(t, p, ctx)
	if err == nil && (id == "runner-abc" || id == "") {
		t.Fatalf("id = %q, want the pool VM's name", id)
	}
	if err != nil {
		t.Fatalf("StartInstance() error = %v, want the launched VM handed to the controller", err)
	}
	assertHandedOver(t, p, cmd, id, err)
	// The pool names the VM, so the line must name both the runner and the VM.
	var line string
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "cancelled after launch") {
			line = l
		}
	}
	if !strings.Contains(line, "runner=runner-abc") || !strings.Contains(line, "vm="+id) {
		t.Fatalf("hand-over line = %q, want runner=runner-abc and vm=%s", line, id)
	}
}

// P4: the drain cancels the launch exec itself. A killed `tart exec` returns
// "signal: killed", not context.Canceled, and the runner may have started.
func TestTartProvider_CancelDuringLaunch_HandsVMOver(t *testing.T) {
	p, cmd, ctx, logs := newCancelProvider(launchCmd, errors.New("signal: killed"))
	id, err := startWithin(t, p, ctx)
	if id != "runner-abc" && err == nil {
		t.Fatalf("id = %q, want runner-abc", id)
	}
	assertHandedOver(t, p, cmd, "runner-abc", err)
	if out := logs.String(); !strings.Contains(out, "signal: killed") {
		t.Fatalf("the hand-over log does not carry the start error:\n%s", out)
	}
}

// C1 (control): a cancel before the launch still deletes the VM; no runner
// was started, so none can hold a job.
func TestTartProvider_CancelBeforeLaunch_DestroysVM(t *testing.T) {
	p, cmd, ctx, _ := newCancelProvider(jitWriteCmd, errors.New("signal: killed"))
	_, err := startWithin(t, p, ctx)
	if err == nil {
		t.Fatal("StartInstance() succeeded although it was cancelled before the runner was launched")
	}
	if n := cmd.callCount("tart exec runner-abc" + jitWriteCmd); n != 1 {
		t.Fatalf("JIT writes = %d, want 1 (the test must reach the write)", n)
	}
	if n := cmd.callCount("tart exec runner-abc" + launchCmd); n != 0 {
		t.Fatalf("runner launches = %d, want 0", n)
	}
	if n := cmd.callCount("tart stop runner-abc"); n != 1 {
		t.Fatalf("tart stop calls = %d, want 1 (destroyVM)", n)
	}
	if _, ok := p.activeVMs.Load("runner-abc"); ok {
		t.Fatal("a VM cancelled before the launch is still tracked")
	}
}

// With a live context, a failed start still deletes the VM: see
// TestTartProvider_StartInstance_RunnerExitsBeforeListening,
// TestTartProvider_StartInstance_RunnerExitsRightAfterConnecting and
// TestTartProvider_StartInstance_RunnerNeverConnects (tart_test.go).
