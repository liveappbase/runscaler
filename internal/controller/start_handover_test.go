package controller

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"
)

// The Tart provider hands a launched VM over when a drain cancels its start
// (its runner may already hold a GitHub job). These tests pin the controller
// half of that contract: a start that succeeds while draining is deregistered;
// a runner GitHub says holds a job is kept until its job completes, and any
// other is removed with reason drain (the line the drain cut report reads).

// handOverProvider starts nothing until its context is cancelled, then
// returns success, as the Tart provider does for a launched runner.
type handOverProvider struct {
	started chan string
	ms      *mockScaleset
	mu      sync.Mutex
	removed []string
	// deregsAtRemove is how many RemoveRunner calls GitHub had seen at each
	// RemoveInstance, so a test can check GitHub was asked first.
	deregsAtRemove []int
}

func (p *handOverProvider) StartInstance(ctx context.Context, name, _ string) (string, error) {
	p.started <- name
	<-ctx.Done()
	return "instance-" + name, nil
}

func (p *handOverProvider) RemoveInstance(_ context.Context, id string) error {
	n := len(p.ms.deregisteredIDs())
	p.mu.Lock()
	defer p.mu.Unlock()
	p.removed = append(p.removed, id)
	p.deregsAtRemove = append(p.deregsAtRemove, n)
	return nil
}

func (p *handOverProvider) Shutdown(context.Context) {}

func (p *handOverProvider) removedIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.removed)
}

func startHandOver(t *testing.T, ms *mockScaleset) (*ScaleSetController, *handOverProvider, *logRecorder, string, chan error) {
	t.Helper()
	hp := &handOverProvider{started: make(chan string, 1), ms: ms}
	rec := &logRecorder{}
	s := NewScaleSetController(1, 0, 5, hp, ms, slog.New(rec))
	t.Cleanup(func() { s.Shutdown(context.Background()) })
	if _, err := s.HandleDesiredRunnerCount(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	var name string
	select {
	case name = <-hp.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the controller never started a runner")
	}
	done := make(chan error, 1)
	go func() { done <- s.Drain(context.Background()) }()
	return s, hp, rec, name, done
}

// K1: GitHub says the handed-over runner holds a job: the drain keeps it and
// waits for that job.
func TestDrainKeepsHandedOverRunnerGitHubAssigned(t *testing.T) {
	ms := &mockScaleset{removeErr: map[int]error{1: errJobStillRunning}}
	s, hp, rec, name, done := startHandOver(t, ms)

	waitFor(t, func() bool { return slices.Contains(ms.deregisteredIDs(), 1) }, "the handed-over runner was not deregistered")
	waitFor(t, func() bool {
		phase, ok := s.instances.phase(name)
		return ok && phase == instanceBusy
	}, "the handed-over runner GitHub assigned a job was not kept as busy")
	if slices.Contains(hp.removedIDs(), "instance-"+name) {
		t.Fatal("the drain removed a handed-over runner GitHub had assigned a job to")
	}
	select {
	case err := <-done:
		t.Fatalf("Drain returned (%v) while the kept runner's job was running", err)
	case <-time.After(50 * time.Millisecond):
	}

	ctx := context.Background()
	if err := s.HandleJobStarted(ctx, &scaleset.JobStarted{JobMessageBase: scaleset.JobMessageBase{JobID: "job-1"}, RunnerName: name}); err != nil {
		t.Fatal(err)
	}
	if err := s.HandleJobCompleted(ctx, &scaleset.JobCompleted{JobMessageBase: scaleset.JobMessageBase{JobID: "job-1"}, RunnerName: name, Result: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Drain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the drain did not end after the kept runner's job completed")
	}
	e := waitForLog(t, rec, "Runner removed")
	assertInfoAttrs(t, e, map[string]string{"name": name, "reason": "job-completed", "result": "succeeded"})
}

// K2: GitHub removes the handed-over runner (it held no job): the drain
// removes its VM with reason drain.
func TestDrainRemovesHandedOverRunnerWithNoJob(t *testing.T) {
	ms := &mockScaleset{}
	_, hp, rec, name, done := startHandOver(t, ms)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Drain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the drain did not end")
	}
	if !slices.Contains(hp.removedIDs(), "instance-"+name) {
		t.Fatal("the handed-over runner with no job was not removed")
	}
	hp.mu.Lock()
	first := hp.deregsAtRemove[0]
	hp.mu.Unlock()
	if first < 1 {
		t.Fatal("the handed-over runner's VM was removed before GitHub was asked to remove the runner")
	}
	e := waitForLog(t, rec, "Runner removed")
	assertInfoAttrs(t, e, map[string]string{"name": name, "instanceID": "instance-" + name, "reason": "drain"})
}

// K3: GitHub fails the first removal of the handed-over runner. The drain asks
// again, then removes the VM with reason drain: the hand-over cannot leave a
// VM behind on a GitHub error.
func TestDrainRetriesHandedOverRunnerDeregistration(t *testing.T) {
	ms := &mockScaleset{removeErrOnce: map[int]error{1: errors.New("GitHub unavailable")}}
	_, hp, rec, name, done := startHandOver(t, ms)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Drain: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the drain did not end after GitHub's second answer")
	}
	if got := ms.deregisteredIDs(); len(got) != 2 || got[0] != 1 || got[1] != 1 {
		t.Fatalf("RemoveRunner calls = %v, want runner 1 asked twice", got)
	}
	if got := hp.removedIDs(); len(got) != 1 || got[0] != "instance-"+name {
		t.Fatalf("removed = %v, want instance-%s once", got, name)
	}
	e := waitForLog(t, rec, "Runner removed")
	assertInfoAttrs(t, e, map[string]string{"name": name, "reason": "drain"})
}
