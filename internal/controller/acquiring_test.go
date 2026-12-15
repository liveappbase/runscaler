package controller

// Pins what the broker sees while a message's AcquireJobs RPC is in flight
// (Codex r4 P1), with the release hold off: the offered jobs are demand
// from before the RPC starts until it returns (GitHub may have assigned
// them already); then the acquired ones stay demand and the rest drop. The
// message's own statistics are applied before the RPC, so an unmet
// assignment it reports is demand before the RPC starts. A failed acquire
// still applies the message's starts and completions (Codex r4 P2-3), and
// its redelivery does not apply them twice.

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"testing"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/metrics"
)

func claim(b *capacity.Broker) capacity.Busy {
	l, busy := b.TryAcquire()
	if l != nil {
		l.Release()
		return "granted"
	}
	return busy
}

func newDemandHandler(t *testing.T, limit int, opts ...Option) (*capacity.Broker, *ScaleSetController, *MessageHandler, *fakeAcquirer) {
	t.Helper()
	b := capacity.NewBroker(limit)
	a := b.Register("ci", 0)
	s := NewScaleSetController(1, 0, 4, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler), append([]Option{WithCapacityAllocator(a)}, opts...)...)
	t.Cleanup(func() { s.Shutdown(context.Background()) })
	holdStarts(s)
	acq := &fakeAcquirer{}
	h := NewMessageHandler(acq, s, &metrics.Recorder{}, slog.New(slog.DiscardHandler))
	if err := h.Scale(context.Background(), initialMessage(0)); err != nil {
		t.Fatal(err)
	}
	return b, s, h, acq
}

// A claim while AcquireJobs is in flight is busy ci-waiting: GitHub may
// have assigned the job already. After the RPC an acquired job stays
// demand; one GitHub did not give drops. Control: before the message the
// claim is granted.
func TestAClaimDuringTheAcquireRPCIsRefused(t *testing.T) {
	for _, acquired := range []bool{true, false} {
		t.Run(map[bool]string{true: "acquired", false: "not acquired"}[acquired], func(t *testing.T) {
			b, _, h, acq := newDemandHandler(t, 1)
			if got := claim(b); got != "granted" {
				t.Fatalf("control: before the offer a claim is granted, got %q", got)
			}
			var during capacity.Busy
			acq.before = func() { during = claim(b) }
			if !acquired {
				acq.grant = func([]int64) []int64 { return nil }
			}
			if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(0), JobAvailableMessages: jobs(7)}); err != nil {
				t.Fatal(err)
			}
			if during != capacity.BusyCIWaiting {
				t.Fatalf("a claim during the acquire RPC got %q: the offered job may be assigned already, want busy ci-waiting", during)
			}
			after := claim(b)
			if acquired && after != capacity.BusyCIWaiting {
				t.Fatalf("after the RPC the acquired job is demand: got %q, want busy ci-waiting", after)
			}
			if !acquired && after != "granted" {
				t.Fatalf("control: a job GitHub did not give drops after the RPC: got %q, want granted", after)
			}
		})
	}
}

// A message reports an assigned job with no runner and offers a new one:
// at the start of its acquire both are demand (waiters 2) and a claim is
// busy ci-waiting. Control: with nothing unmet only the offer waits.
func TestAMessagesUnmetAssignmentIsDemandBeforeItsAcquire(t *testing.T) {
	for _, unmet := range []int{1, 0} {
		b, _, h, acq := newDemandHandler(t, 2)
		var during capacity.Busy
		waiters := -1
		acq.before = func() { waiters = b.Snapshot().Waiters; during = claim(b) }
		if err := h.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1, Statistics: stats(unmet), JobAvailableMessages: jobs(8)}); err != nil {
			t.Fatal(err)
		}
		if waiters != unmet+1 {
			t.Fatalf("unmet %d: waiters at the start of the acquire %d, want %d: the message's statistics apply before its RPC", unmet, waiters, unmet+1)
		}
		if during != capacity.BusyCIWaiting {
			t.Fatalf("unmet %d: a claim at the start of the acquire got %q, want busy ci-waiting", unmet, during)
		}
	}
}

// A failed acquire returns its error (the message is not acked) but the
// message's job completion is applied: the runner leaves. The redelivered
// message acquires again and does not apply the completion twice.
// Control: the same message with a working acquire.
func TestAFailedAcquireStillAppliesTheCompletions(t *testing.T) {
	for _, fail := range []bool{true, false} {
		h, s, acq, recorder := newTestMessageHandler(t, 0, 5)
		ctx := context.Background()
		s.instances.addIdle("runner-abc", "instance-abc")
		if err := h.Scale(ctx, initialMessage(1)); err != nil {
			t.Fatal(err)
		}
		s.instances.markBusy("runner-abc", jobRef{id: "job-300"})
		msg := &scaleset.RunnerScaleSetMessage{
			MessageID:            9,
			Statistics:           stats(0),
			JobAvailableMessages: []*scaleset.JobAvailable{jobAvailable(301)},
			JobCompletedMessages: []*scaleset.JobCompleted{{
				JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 300, JobID: "job-300"},
				RunnerName:     "runner-abc",
				Result:         "succeeded",
			}},
		}
		errAcquire := errors.New("acquire failed")
		if fail {
			acq.err = errAcquire
		}
		err := h.Scale(ctx, msg)
		if fail && !errors.Is(err, errAcquire) {
			t.Fatalf("Scale() = %v, want the acquire error (the message stays unacked)", err)
		}
		if !fail && err != nil {
			t.Fatalf("control: Scale() = %v", err)
		}
		if phase, ok := s.instances.phase("runner-abc"); ok && phase != instanceRemoving {
			t.Fatalf("fail=%v: runner phase %v, want removing: the completion applies whatever the acquire did", fail, phase)
		}
		if got := recorder.Snapshot().JobsCompleted; got != 1 {
			t.Fatalf("fail=%v: jobs completed %d, want 1", fail, got)
		}
		if !fail {
			continue
		}
		acq.err = nil
		if err := h.Scale(ctx, msg); err != nil {
			t.Fatalf("Scale(redelivered) = %v", err)
		}
		if want := [][]int64{{301}, {301}}; !reflect.DeepEqual(acq.calls, want) {
			t.Fatalf("AcquireJobs calls %v, want %v: the redelivery acquires again", acq.calls, want)
		}
		if got := recorder.Snapshot().JobsCompleted; got != 1 {
			t.Fatalf("jobs completed after the redelivery %d, want 1: its completion was applied already", got)
		}
	}
}

// A draining set acquires no offered job; it still applies the message's
// completion and acks it. Control: the same message before the drain
// acquires.
func TestADrainingSetAcquiresNothingAndAppliesCompletions(t *testing.T) {
	for _, draining := range []bool{true, false} {
		h, s, acq, recorder := newTestMessageHandler(t, 0, 5)
		ctx := context.Background()
		s.instances.addIdle("runner-abc", "instance-abc")
		if err := h.Scale(ctx, initialMessage(1)); err != nil {
			t.Fatal(err)
		}
		s.instances.markBusy("runner-abc", jobRef{id: "job-400"})
		if draining {
			drainCtx, cancel := context.WithCancel(ctx)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() { defer wg.Done(); _ = s.Drain(drainCtx) }()
			waitFor(t, s.Draining, "the drain did not start")
			defer func() { cancel(); wg.Wait() }()
		}
		err := h.Scale(ctx, &scaleset.RunnerScaleSetMessage{
			MessageID:            5,
			Statistics:           stats(1),
			JobAvailableMessages: []*scaleset.JobAvailable{jobAvailable(401)},
			JobCompletedMessages: []*scaleset.JobCompleted{{
				JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 400, JobID: "job-400"},
				RunnerName:     "runner-abc",
				Result:         "succeeded",
			}},
		})
		if err != nil {
			t.Fatalf("draining=%v: Scale() = %v", draining, err)
		}
		if draining && len(acq.calls) != 0 {
			t.Fatalf("a draining set called AcquireJobs %v: it takes no new work", acq.calls)
		}
		if !draining && len(acq.calls) != 1 {
			t.Fatalf("control: AcquireJobs calls %v, want one", acq.calls)
		}
		if got := recorder.Snapshot().JobsCompleted; got != 1 {
			t.Fatalf("draining=%v: jobs completed %d, want 1", draining, got)
		}
	}
}

// The drain's start wakes the poll loop, so its open poll is replaced by
// one that advertises 0 at once, not when it ends (~50 s). The set has a
// busy runner, so nothing else in the drain signals. Control: no signal
// before the drain.
func TestTheDrainsStartWakesThePollLoop(t *testing.T) {
	var mu sync.Mutex
	var woke []bool
	s := NewScaleSetController(1, 0, 4, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler))
	s.stateChange = func() { mu.Lock(); woke = append(woke, s.Draining()); mu.Unlock() }
	t.Cleanup(func() { s.Shutdown(context.Background()) })
	s.instances.addIdle("runner-abc", "instance-abc")
	s.instances.markBusy("runner-abc", jobRef{id: "job-1"})
	mu.Lock()
	before := len(woke)
	mu.Unlock()
	if before != 0 {
		t.Fatalf("control: %d wakes before the drain", before)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Drain(ctx) }()
	defer func() { cancel(); <-done }()
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(woke) > 0 && woke[0]
	}, "the drain's start must wake the poll loop, with Draining true")
}
