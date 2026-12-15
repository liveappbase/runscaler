package controller

// Pins the replay checkpoint across a failed DeleteMessage (Codex r6 P2-3),
// through the fork's poll loop: the 4th job is acquired, the DELETE fails,
// the next session reports fresh statistics (4 assigned), and GitHub
// delivers the message again. The redelivery applies nothing but its
// acquire: its start and completion count once, and its old statistics (3)
// lower neither the runner target nor the demand, after it and after the
// next idle poll; a dvitest claim with a free slot is busy ci-waiting at
// both. The checkpoint is cleared only once the DELETE succeeded:
// control, with the DELETE ok, the same content later is applied in full.

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/metrics"
	"github.com/ysya/runscaler/internal/poll"
)

// fourthJob starts job 203 on runner-c, completes job 201 on runner-a,
// offers job 204; its statistics count 3.
func fourthJob() *scaleset.RunnerScaleSetMessage {
	return &scaleset.RunnerScaleSetMessage{
		MessageID:            7,
		Statistics:           stats(3),
		JobAvailableMessages: jobs(204),
		JobStartedMessages: []*scaleset.JobStarted{{
			JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 203},
			RunnerName:     "runner-c",
		}},
		JobCompletedMessages: []*scaleset.JobCompleted{{
			JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 201, JobID: "job-201"},
			RunnerName:     "runner-a",
			Result:         "succeeded",
		}},
	}
}

func runScripted(s *ScaleSetController, recorder *metrics.Recorder, assigned int, deleteErr error, msgs ...*scaleset.RunnerScaleSetMessage) (*scriptedSession, *MessageHandler, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &scriptedSession{statistics: stats(assigned), messages: msgs, cancel: cancel, deleteErr: deleteErr}
	h := NewMessageHandler(c, s, recorder, slog.New(slog.DiscardHandler))
	l := &poll.Loop{Client: c, Scaler: h, Advertised: func() (int, uint64) { return 1, 0 }, Logger: slog.New(slog.DiscardHandler)}
	return c, h, l.Run(ctx)
}

func TestAFailedDeleteKeepsTheReplayCheckpoint(t *testing.T) {
	for _, deleteFails := range []bool{true, false} {
		t.Run(map[bool]string{true: "the DELETE fails", false: "the DELETE succeeds"}[deleteFails], func(t *testing.T) {
			b := capacity.NewBroker(4)
			s := NewScaleSetController(1, 0, 4, &mockProvider{}, &mockScaleset{}, slog.New(slog.DiscardHandler), WithCapacityAllocator(b.Register("ci", 0)))
			t.Cleanup(func() { s.Shutdown(context.Background()) })
			holdStarts(s)
			s.instances.addIdle("runner-a", "instance-a")
			s.instances.markBusy("runner-a", jobRef{id: "job-201"})
			s.instances.addIdle("runner-b", "instance-b")
			s.instances.markBusy("runner-b", jobRef{id: "job-202"})
			s.instances.addIdle("runner-c", "instance-c")
			recorder := &metrics.Recorder{}

			var deleteErr error
			if deleteFails {
				deleteErr = errors.New("delete message: 502 Bad Gateway")
			}
			first, _, err := runScripted(s, recorder, 3, deleteErr, fourthJob())
			if !reflect.DeepEqual(first.calls, [][]int64{{204}}) {
				t.Fatalf("session 1 AcquireJobs calls %v, want [[204]]", first.calls)
			}
			if deleteFails && (err == nil || len(first.acked) != 0) {
				t.Fatalf("session 1: Run() = %v, acked %v: a failed DELETE ends the loop", err, first.acked)
			}
			if !deleteFails && !reflect.DeepEqual(first.acked, []int{7}) {
				t.Fatalf("control: session 1 acked %v, want [7]", first.acked)
			}

			// The next session: fresh statistics count the 4th job, then the
			// same message again.
			second, h, _ := runScripted(s, recorder, 4, nil, fourthJob())
			if !reflect.DeepEqual(second.acked, []int{7}) {
				t.Fatalf("session 2 acked %v, want [7]", second.acked)
			}
			snap := recorder.Snapshot()
			if deleteFails {
				// At once, not only after the next idle poll: the replay's old
				// statistics freed no slot for dvitest.
				ciWaitsWithAFreeSlot(t, b, "right after the redelivery")
			}
			if !deleteFails {
				// Acked in session 1: the same content again is a new message.
				if snap.JobsStarted != 2 || desired(s) != 3 {
					t.Fatalf("control: jobs started %d, desired %d; want 2 and 3: the checkpoint is cleared once the DELETE succeeded", snap.JobsStarted, desired(s))
				}
				return
			}
			if snap.JobsStarted != 1 || snap.JobsCompleted != 1 {
				t.Errorf("jobs started %d, completed %d after the redelivery, want 1 and 1: applied once", snap.JobsStarted, snap.JobsCompleted)
			}
			if got := desired(s); got != 4 {
				t.Errorf("desired %d after the redelivery, want 4: the fresh statistics stand", got)
			}
			if err := h.Scale(context.Background(), nil); err != nil {
				t.Fatal(err)
			}
			if got := desired(s); got != 4 {
				t.Errorf("desired %d after the next idle poll, want 4", got)
			}
			if got := s.targetRunnerCount(); got != 4 {
				t.Errorf("runner target %d after the next idle poll, want 4", got)
			}
			// The 4th job waits for a slot, or its runner's start (held to
			// retry later) holds one for a moment.
			if snap := b.Snapshot(); snap.Waiters+snap.InUse-snap.DVitestInUse < 1 {
				t.Errorf("CI waiters %d and slots in use %d after the next idle poll, want one: the 4th job still waits for its runner", snap.Waiters, snap.InUse-snap.DVitestInUse)
			}
			ciWaitsWithAFreeSlot(t, b, "after the next idle poll")
		})
	}
}

// ciWaitsWithAFreeSlot: the pool has a free slot, and a dvitest claim is
// busy ci-waiting, because a CI job still waits for it.
func ciWaitsWithAFreeSlot(t *testing.T, b *capacity.Broker, when string) {
	t.Helper()
	if snap := b.Snapshot(); snap.InUse >= snap.Limit {
		t.Fatalf("%s: slots in use %d of %d, want a free one", when, snap.InUse, snap.Limit)
	}
	l, busy := b.TryAcquire()
	if l != nil {
		l.Release()
		t.Errorf("%s: a dvitest claim was granted, want busy ci-waiting: the 4th job waits for that slot", when)
		return
	}
	if busy != capacity.BusyCIWaiting {
		t.Errorf("%s: a dvitest claim got busy %q, want ci-waiting", when, busy)
	}
}
