package provider

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// runBlocksCommandRunner answers every command like mockCommandRunner, except
// `tart run`, which blocks until its context ends — the way exec.CommandContext
// kills a real `tart run` when that context is cancelled.
type runBlocksCommandRunner struct {
	*mockCommandRunner
	running *atomic.Int32 // tart run calls that have not returned; may be nil
}

func (r runBlocksCommandRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if name == "tart" && len(args) > 0 && args[0] == "run" {
		r.mockCommandRunner.mu.Lock()
		r.mockCommandRunner.calls = append(r.mockCommandRunner.calls, cmdCall{name: name, args: args})
		r.mockCommandRunner.mu.Unlock()
		if r.running != nil {
			r.running.Add(1)
			defer r.running.Add(-1)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return r.mockCommandRunner.Run(ctx, name, args...)
}

func (r runBlocksCommandRunner) RunStreaming(ctx context.Context, name string, args ...string) error {
	_, err := r.Run(ctx, name, args...)
	return err
}

func newRunBlocksProvider() *TartProvider {
	cmd := &mockCommandRunner{results: map[string]cmdResult{
		"tart clone": {}, "tart exec": {}, "tart stop": {}, "tart delete": {},
	}}
	p := newTestTartProvider(cmd)
	p.cmd = runBlocksCommandRunner{cmd, nil}
	return p
}

func vmDoneWithin(t *testing.T, p *TartProvider, id string, d time.Duration) bool {
	t.Helper()
	vm, ok := p.activeVMs.Load(id)
	if !ok {
		t.Fatalf("instance %s is not tracked", id)
	}
	select {
	case <-vm.done:
		return true
	case <-time.After(d):
		return false
	}
}

// A drain cancels the controller's work context (Drain -> stopWork ->
// cancelWork). The busy VM started under that context must keep running, so
// its job can finish; only RemoveInstance or Shutdown may end it (#95).
func TestTartProvider_CancelledStartContext_KeepsBusyVMRunning(t *testing.T) {
	p := newRunBlocksProvider()
	workCtx, cancelWork := context.WithCancel(context.Background())

	id, err := p.StartInstance(workCtx, "runner-abc", "jit")
	if err != nil {
		t.Fatalf("StartInstance() error: %v", err)
	}
	cancelWork()

	if vmDoneWithin(t, p, id, 200*time.Millisecond) {
		t.Fatal("tart run ended when the start context was cancelled; a drain would kill the busy VM")
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatalf("RemoveInstance() error: %v", err)
	}
}

// Control: with the start context still live, RemoveInstance ends tart run.
// The fake must be able to report an ended VM, or the test above proves nothing.
func TestTartProvider_RemoveInstance_EndsTartRun(t *testing.T) {
	p := newRunBlocksProvider()

	id, err := p.StartInstance(context.Background(), "runner-abc", "jit")
	if err != nil {
		t.Fatalf("StartInstance() error: %v", err)
	}
	vm, _ := p.activeVMs.Load(id)
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatalf("RemoveInstance() error: %v", err)
	}
	select {
	case <-vm.done:
	case <-time.After(2 * time.Second):
		t.Fatal("tart run still running after RemoveInstance")
	}
}

// The same for a VM taken from the warm pool: stopping the pool (its context
// is cancelled) removes idle warm VMs, but a VM a runner already took keeps
// running until RemoveInstance.
func TestTartProvider_PoolStop_KeepsTakenVMRunning(t *testing.T) {
	p := newRunBlocksProvider()
	p.poolSize = 1
	poolParent, cancelPool := context.WithCancel(context.Background())
	p.StartPool(poolParent)

	id, err := p.StartInstance(context.Background(), "runner-abc", "jit")
	if err != nil {
		t.Fatalf("StartInstance() error: %v", err)
	}
	cancelPool()

	if vmDoneWithin(t, p, id, 200*time.Millisecond) {
		t.Fatal("tart run of a taken pool VM ended when the pool stopped")
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatalf("RemoveInstance() error: %v", err)
	}
	p.Shutdown(context.Background())
}

// Cancelling the start context while the guest agent has not answered still
// ends the boot and its tart run: the VM outlives a drain only once it runs.
func TestTartProvider_CancelDuringBoot_EndsTartRun(t *testing.T) {
	cmd := &mockCommandRunner{results: map[string]cmdResult{
		"tart clone": {}, "tart stop": {}, "tart delete": {},
		"tart exec": {err: errExecNotReady},
	}}
	p := newTestTartProvider(cmd)
	running := &atomic.Int32{}
	p.cmd = runBlocksCommandRunner{cmd, running}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)

	errc := make(chan error, 1)
	go func() {
		_, err := p.StartInstance(ctx, "runner-abc", "jit")
		errc <- err
	}()
	select {
	case err := <-errc:
		if err == nil {
			t.Fatal("StartInstance() succeeded although the guest agent never answered")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StartInstance() did not return after its context was cancelled during boot")
	}
	if n := cmd.callCount("tart stop runner-abc"); n != 1 {
		t.Fatalf("tart stop calls = %d, want 1 (destroyVM after a cancelled boot)", n)
	}
	if cmd.callCount("tart run runner-abc") != 1 {
		t.Fatal("the boot never started tart run; the test proves nothing")
	}
	deadline := time.Now().Add(2 * time.Second)
	for running.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("tart run still running after a boot cancelled before the guest agent answered")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

var errExecNotReady = errors.New("guest agent not ready")

// With the VM no longer tied to the work context, RemoveInstance is the only
// thing that ends tart run at Shutdown. When tart stop and tart delete both
// fail, the VM must still end, or it outlives runscaler and holds a host slot.
func TestTartProvider_RemoveInstance_StopAndDeleteFail_EndsTartRun(t *testing.T) {
	cmd := &mockCommandRunner{results: map[string]cmdResult{
		"tart clone": {}, "tart exec": {},
		"tart stop":   {err: errors.New("tart stop failed")},
		"tart delete": {err: errors.New("tart delete failed")},
	}}
	p := newTestTartProvider(cmd)
	p.cmd = runBlocksCommandRunner{cmd, nil}

	id, err := p.StartInstance(context.Background(), "runner-abc", "jit")
	if err != nil {
		t.Fatalf("StartInstance() error: %v", err)
	}
	vm, _ := p.activeVMs.Load(id)
	if err := p.RemoveInstance(context.Background(), id); err == nil {
		t.Fatal("RemoveInstance() = nil, want the delete error so the controller retries")
	}
	select {
	case <-vm.done:
	case <-time.After(2 * time.Second):
		t.Fatal("tart run still running after RemoveInstance with failing stop and delete")
	}
}
