package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"

	"github.com/ysya/runscaler/internal/metrics"
	"github.com/ysya/runscaler/internal/poll"
)

// JobAcquirer claims the jobs a message offers. The listener's message session
// client satisfies it.
type JobAcquirer interface {
	AcquireJobs(ctx context.Context, requestIDs []int64) ([]int64, error)
}

// MessageHandler passes one listener session's messages to a controller,
// doing what the SDK listener did itself before v0.5.0. The listener now acks
// a message only after Scale returns nil, so an error leaves the message to
// be delivered again instead of losing it.
//
// The offered jobs count as demand from before AcquireJobs starts, since
// GitHub may assign them before its answer comes back. Job starts and
// completions are applied next, then the desired runner count, which
// clears the completion barrier they set, and only then are the offered
// jobs acquired: the slot pool sees the message's own statistics before
// the RPC, and a failed acquire leaves the rest of the message applied. A
// failed acquire keeps the offered jobs as demand (GitHub may have assigned
// them before the error) until fresh statistics count them or 10 minutes
// pass. A message stays marked applied until the poll loop's DELETE of it
// succeeds (Acked): its redelivery, after a failed acquire or a failed
// DELETE, comes after the next session's initial message and only
// acquires: it applies none of its starts, completions or statistics
// again, so the session's fresh statistics stand. Acquiring an
// already acquired job again is a no-op. A draining controller acquires
// nothing: GitHub offers those jobs again. That holds from the drain's
// start: the handler looks again just before the RPC, the drain's start
// cancels an RPC in flight, and AdmissionClient refuses each request of it,
// a retry too, from the moment the drain sets its flag. An idle poll carries no message;
// the last statistics then refresh the desired count, which the controller
// needs to resume scaling after a runner exits without a completion
// message.
//
// Scale is not safe for concurrent use; the listener never calls it
// concurrently.
type MessageHandler struct {
	acquirer       JobAcquirer
	controller     *ScaleSetController
	recorder       *metrics.Recorder
	logger         *slog.Logger
	lastStatistics *scaleset.RunnerScaleSetStatistic
}

var (
	_ listener.Scaler = (*MessageHandler)(nil)
	_ poll.Acker      = (*MessageHandler)(nil)
)

// NewMessageHandler returns a handler for one listener session.
func NewMessageHandler(acquirer JobAcquirer, s *ScaleSetController, recorder *metrics.Recorder, logger *slog.Logger) *MessageHandler {
	return &MessageHandler{acquirer: acquirer, controller: s, recorder: recorder, logger: logger}
}

// Scale handles one poll result: a message, or nil for an idle poll.
func (h *MessageHandler) Scale(ctx context.Context, msg *scaleset.RunnerScaleSetMessage) error {
	if msg == nil {
		if h.lastStatistics == nil {
			return nil
		}
		return h.updateDemand(ctx, h.lastStatistics)
	}

	ids := make([]int64, 0, len(msg.JobAvailableMessages))
	for _, job := range msg.JobAvailableMessages {
		ids = append(ids, job.RunnerRequestID)
	}
	acquire := len(ids) > 0 && !h.controller.Draining()
	if acquire {
		h.controller.BeginAcquire(ids)
	}
	acquired, sent, err := h.handle(ctx, msg, redeliveryKey(msg), ids, acquire)
	if acquire {
		if err != nil && sent {
			// GitHub may have assigned them before the error: they stay
			// demand until fresh statistics count them, or 10 minutes.
			acquired = ids
		}
		h.controller.NoteAcquired(acquired)
	}
	return err
}

// handle applies msg and acquires ids; sent reports that the AcquireJobs
// call was made.
func (h *MessageHandler) handle(ctx context.Context, msg *scaleset.RunnerScaleSetMessage, key string, ids []int64, acquire bool) (acquired []int64, sent bool, err error) {
	if !h.controller.handledBefore(key) {
		if err := h.apply(ctx, msg, key); err != nil {
			return nil, false, err
		}
	}
	if len(ids) > 0 && !acquire {
		h.logger.Info("Not acquiring the offered jobs: this runner is draining, and GitHub offers them again",
			slog.Int("count", len(ids)))
	}
	if !acquire {
		return nil, false, nil
	}
	// The RPC, and any SDK retry of it, ends when the drain starts. The
	// drain may have started while the message was applied: look again
	// once the context watches for it.
	rpcCtx, stop := h.controller.untilDrain(ctx)
	defer stop()
	// The drain's cancel runs in another goroutine; the admission gate
	// refuses each request, a retry too, from the drain's start itself.
	rpcCtx, gate := withAdmission(rpcCtx, h.controller.Draining)
	if h.controller.Draining() {
		h.logger.Info("Not acquiring the offered jobs: this runner began draining, and GitHub offers them again",
			slog.Int("count", len(ids)))
		return nil, false, nil
	}
	h.logger.Info("Acquiring jobs", slog.Int("count", len(ids)))
	acquired, err = h.acquirer.AcquireJobs(rpcCtx, ids)
	if err != nil && ctx.Err() == nil && h.controller.Draining() && errors.Is(err, ErrDraining) && !gate.sent.Load() {
		// The gate refused the first request: GitHub saw none.
		h.logger.Info("Not acquiring the offered jobs: this runner began draining, and GitHub offers them again",
			slog.Int("count", len(ids)))
		return nil, false, nil
	}
	if err != nil && ctx.Err() == nil && h.controller.Draining() {
		// The drain stopped it. GitHub may have assigned the jobs before
		// that, so they stay demand; the message is handled.
		h.logger.Info("The drain stopped acquiring the offered jobs", slog.Int("count", len(ids)), slog.Any("error", err))
		return ids, true, nil
	}
	if err != nil {
		return nil, true, fmt.Errorf("failed to acquire jobs: %w", err)
	}
	h.logger.Info("Jobs acquired", slog.Int("count", len(acquired)))
	return acquired, true, nil
}

// Acked clears the replay checkpoint of msg once the poll loop's
// DeleteMessage for it succeeded: until then GitHub may deliver it again
// (a failed DELETE ends the session), and that replay must apply nothing
// but its acquire, so its old statistics do not replace the next session's
// fresh ones.
func (h *MessageHandler) Acked(msg *scaleset.RunnerScaleSetMessage) {
	h.controller.markHandled(redeliveryKey(msg), true)
}

// redeliveryKey identifies a message across sessions: its id and its whole
// body, so a different message that reuses the id is not taken for a
// redelivery. The initial message, built from each session's fresh
// statistics, has none: it is never delivered again.
func redeliveryKey(msg *scaleset.RunnerScaleSetMessage) string {
	if msg.MessageID == listener.InitialMessageID {
		return ""
	}
	b, err := json.Marshal(msg)
	if err != nil {
		return ""
	}
	return string(b)
}

// apply applies a message's statistics, starts and completions, then its
// desired count.
func (h *MessageHandler) apply(ctx context.Context, msg *scaleset.RunnerScaleSetMessage, key string) error {
	if msg.Statistics != nil {
		h.lastStatistics = msg.Statistics
		h.recorder.RecordStatistics(msg.Statistics)
		// These statistics are newer than every earlier acquire, so they
		// count those jobs; the desired count below replaces them in one
		// update. This message's own offers are counted apart (acquiring).
		h.controller.SupersedeAcquired()
		defer h.controller.EndHandoff()
	}
	for _, job := range msg.JobStartedMessages {
		h.controller.EndAcquired(job.RunnerRequestID)
		h.recorder.RecordJobStarted(job)
		if err := h.controller.HandleJobStarted(ctx, job); err != nil {
			return fmt.Errorf("failed to handle job started: %w", err)
		}
	}
	for _, job := range msg.JobCompletedMessages {
		h.controller.EndAcquired(job.RunnerRequestID)
		h.recorder.RecordJobCompleted(job)
		if err := h.controller.HandleJobCompleted(ctx, job); err != nil {
			return fmt.Errorf("failed to handle job completed: %w", err)
		}
	}
	// A failure from here on leaves the starts and completions applied.
	h.controller.markHandled(key, false)
	if msg.Statistics == nil {
		return nil
	}
	return h.updateDemand(ctx, msg.Statistics)
}

func (h *MessageHandler) updateDemand(ctx context.Context, statistics *scaleset.RunnerScaleSetStatistic) error {
	desired, err := h.controller.HandleDesiredRunnerCount(ctx, statistics.TotalAssignedJobs)
	if err != nil {
		return fmt.Errorf("failed to handle desired runner count: %w", err)
	}
	h.recorder.RecordDesiredRunners(desired)
	return nil
}
