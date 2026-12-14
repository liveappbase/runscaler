package controller

// Pins the production sequence after a failed acquire (Opus r5 P3, Codex
// r5 P1), through the fork's poll loop: the loop ends; the next session's
// loop first hands over its initial message (id -1, the session's fresh
// statistics), then GitHub delivers the unacked message again. The
// redelivery only acquires: its starts and completions were applied
// already, and its old statistics must not replace the fresh ones. The
// marker is keyed by the message, not only by its id, so a different
// message with a reused id is applied in full.

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"

	"github.com/actions/scaleset"
	"github.com/google/uuid"

	"github.com/ysya/runscaler/internal/metrics"
	"github.com/ysya/runscaler/internal/poll"
)

// scriptedSession is one listener session for poll.Loop: its initial
// statistics, the messages it serves in order, and the acks. It cancels
// the run once the messages are used up.
type scriptedSession struct {
	fakeAcquirer
	statistics *scaleset.RunnerScaleSetStatistic
	messages   []*scaleset.RunnerScaleSetMessage
	acked      []int
	deleteErr  error // DeleteMessage fails with it
	cancel     context.CancelFunc
}

func (c *scriptedSession) Session() scaleset.RunnerScaleSetSession {
	return scaleset.RunnerScaleSetSession{SessionID: uuid.New(), Statistics: c.statistics}
}

func (c *scriptedSession) GetMessage(ctx context.Context, _, _ int) (*scaleset.RunnerScaleSetMessage, error) {
	if len(c.messages) == 0 {
		c.cancel()
		return nil, ctx.Err()
	}
	msg := c.messages[0]
	c.messages = c.messages[1:]
	return msg, nil
}

func (c *scriptedSession) DeleteMessage(_ context.Context, messageID int) error {
	if c.deleteErr != nil {
		return c.deleteErr
	}
	c.acked = append(c.acked, messageID)
	return nil
}

// runSession runs one session's poll loop to its end, as listenOnce does.
func runSession(s *ScaleSetController, recorder *metrics.Recorder, assigned int, acquireErr error, msgs ...*scaleset.RunnerScaleSetMessage) (*scriptedSession, *MessageHandler, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &scriptedSession{statistics: stats(assigned), messages: msgs, cancel: cancel}
	c.err = acquireErr
	h := NewMessageHandler(c, s, recorder, slog.New(slog.DiscardHandler))
	l := &poll.Loop{Client: c, Scaler: h, Advertised: func() (int, uint64) { return 1, 0 }, Logger: slog.New(slog.DiscardHandler)}
	return c, h, l.Run(ctx)
}

func desired(s *ScaleSetController) int {
	s.desiredMu.Lock()
	defer s.desiredMu.Unlock()
	return s.desiredRunners
}

func startedOn(runner string, requestID int64, assigned int, offer ...int64) *scaleset.RunnerScaleSetMessage {
	return &scaleset.RunnerScaleSetMessage{
		MessageID:            7,
		Statistics:           stats(assigned),
		JobAvailableMessages: jobs(offer...),
		JobStartedMessages: []*scaleset.JobStarted{{
			JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: requestID},
			RunnerName:     runner,
		}},
	}
}

func TestARedeliveryAfterANewSessionOnlyAcquires(t *testing.T) {
	s, _, _ := newTestController(t, 0, 5)
	recorder := &metrics.Recorder{}
	s.instances.addIdle("runner-abc", "instance-abc")
	msg := startedOn("runner-abc", 200, 1, 201) // its statistics: 1 assigned

	first, _, err := runSession(s, recorder, 1, errors.New("acquire: 502 Bad Gateway"), msg)
	if err == nil || len(first.acked) != 0 {
		t.Fatalf("session 1: Run() = %v, acked %v: a failed acquire ends the loop and acks nothing", err, first.acked)
	}
	if got := recorder.Snapshot().JobsStarted; got != 1 {
		t.Fatalf("session 1: jobs started %d, want 1", got)
	}

	// The next session's fresh statistics: 3 assigned.
	second, h, _ := runSession(s, recorder, 3, nil, msg)
	if !reflect.DeepEqual(second.acked, []int{7}) {
		t.Fatalf("session 2 acked %v, want [7]", second.acked)
	}
	if want := [][]int64{{201}}; !reflect.DeepEqual(second.calls, want) {
		t.Fatalf("session 2 AcquireJobs calls %v, want %v: the redelivery acquires", second.calls, want)
	}
	if got := recorder.Snapshot().JobsStarted; got != 1 {
		t.Errorf("jobs started %d after the redelivery, want 1: its start was applied in session 1", got)
	}
	if got := desired(s); got != 3 {
		t.Errorf("desired %d after the redelivery, want 3: the new session's fresh statistics win over the redelivered message's old ones", got)
	}
	if err := h.Scale(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if got := desired(s); got != 3 {
		t.Fatalf("desired %d after an idle poll, want 3: the cached statistics are the fresh ones", got)
	}
}

// Control: a different message that reuses the failed message's id is
// applied in full: its start counts and its statistics apply.
func TestADifferentMessageWithTheSameIDIsApplied(t *testing.T) {
	s, _, _ := newTestController(t, 0, 5)
	recorder := &metrics.Recorder{}
	s.instances.addIdle("runner-abc", "instance-abc")
	s.instances.addIdle("runner-def", "instance-def")

	if _, _, err := runSession(s, recorder, 1, errors.New("acquire: connection reset"), startedOn("runner-abc", 200, 1, 201)); err == nil {
		t.Fatal("session 1: want the acquire error")
	}
	second, _, _ := runSession(s, recorder, 3, nil, startedOn("runner-def", 300, 4))
	if !reflect.DeepEqual(second.acked, []int{7}) {
		t.Fatalf("session 2 acked %v, want [7]", second.acked)
	}
	if got := recorder.Snapshot().JobsStarted; got != 2 {
		t.Errorf("jobs started %d, want 2: a different message with a reused id is not a redelivery", got)
	}
	if got := desired(s); got != 4 {
		t.Errorf("desired %d, want 4: the different message's statistics apply", got)
	}
}
