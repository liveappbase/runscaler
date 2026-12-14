// Package poll is the fork's own message loop: each GetMessage carries what
// the set can get now, and a change re-polls.
package poll

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
	"github.com/google/uuid"
)

// Client is the message session the loop polls.
type Client interface {
	GetMessage(ctx context.Context, lastMessageID, maxCapacity int) (*scaleset.RunnerScaleSetMessage, error)
	DeleteMessage(ctx context.Context, messageID int) error
	Session() scaleset.RunnerScaleSetSession
}

// Stats are the loop's counters for healthz.
type Stats struct {
	Advertised     atomic.Int64
	RePolls        atomic.Int64
	RateLimited    atomic.Int64
	ServerErrors   atomic.Int64
	AcquiresAtZero atomic.Int64
}

// Loop polls Client and hands each result to Scaler. Advertised is read at
// each GetMessage, with the read mark the Watch hears at PollOpen; a signal on Changes starts a window (Coalesce, 1 s) at
// whose end a changed value cancels the open poll and polls again. A
// cancelled poll acks nothing, so its message comes again.
type Loop struct {
	Client Client
	Scaler listener.Scaler
	// Advertised returns the value to advertise and read, an opaque mark of
	// when it was read (the slot pool's release count), told to Watch.
	Advertised func() (n int, read uint64)
	Changes    <-chan struct{}
	Coalesce   time.Duration
	Stats      *Stats
	Logger     *slog.Logger
	// IdleRefresh: a re-poll with no message re-applies the cached
	// statistics (Scale(nil)) once this long has passed since the last
	// Scale, as an idle poll (held ~50 s) does. Default 50 s.
	IdleRefresh time.Duration
	// Watch, when set, is told about each poll (the slot pool's hold).
	Watch Watch
	// Draining, when set and true, means the set takes no new work: its
	// polls advertise 0, and an offer is not acquired (the Scaler's part),
	// so it is no acquire at 0. The drain's start must signal Changes.
	Draining func() bool
}

// Acker is a Scaler that hears when a message it handled is acked: its
// DeleteMessage succeeded, so GitHub delivers it no more.
type Acker interface {
	Acked(msg *scaleset.RunnerScaleSetMessage)
}

// Watch hears when a poll that carries the current advertised value is open
// (a new poll, or an open one whose value did not change at a notification),
// with the mark of the Advertised read whose value it carries,
// whether its HTTP request is at GitHub now (through WireClient), and when it
// ends: answered and applied (ok, once Scale has returned, so a job it
// offered is demand by then) or failed (the poll or Scale). The loop's own
// re-poll cancel ends nothing.
type Watch interface {
	PollOpen(read uint64)
	PollOnWire(open bool)
	PollClosed(ok bool)
}

func (l *Loop) idleRefresh() time.Duration {
	if l.IdleRefresh > 0 {
		return l.IdleRefresh
	}
	return 50 * time.Second
}

func (l *Loop) coalesce() time.Duration {
	if l.Coalesce > 0 {
		return l.Coalesce
	}
	return time.Second
}

// Run polls until ctx ends or a call fails.
func (l *Loop) Run(ctx context.Context) error {
	if l.Stats == nil {
		l.Stats = &Stats{}
	}
	if l.Logger == nil {
		l.Logger = slog.New(slog.DiscardHandler)
	}
	session := l.Client.Session()
	if session.SessionID == uuid.Nil || session.Statistics == nil {
		return errors.New("initial session is incomplete")
	}
	if err := l.Scaler.Scale(ctx, &scaleset.RunnerScaleSetMessage{MessageID: listener.InitialMessageID, Statistics: session.Statistics}); err != nil {
		return fmt.Errorf("failed to handle initial session statistics: %w", err)
	}
	last := 0
	lastScale := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		advertised, read := l.wire()
		l.Stats.Advertised.Store(int64(advertised))
		msg, polled, err := l.poll(ctx, last, advertised, read)
		if err != nil {
			l.closed(false)
			l.count(err)
			return fmt.Errorf("failed to get message: %w", err)
		}
		if !polled && time.Since(lastScale) < l.idleRefresh() {
			continue
		}
		lastScale = time.Now()
		if msg != nil && len(msg.JobAvailableMessages) > 0 && advertised == 0 && !l.draining() {
			l.Stats.AcquiresAtZero.Add(1)
			l.Logger.Warn("Job offered while this set advertised 0; acquiring it, it waits here for a slot",
				slog.Int("jobs", len(msg.JobAvailableMessages)))
		}
		err = l.Scaler.Scale(ctx, msg)
		if polled {
			l.closed(err == nil) // only now is a job it offered demand
		}
		if err != nil {
			return fmt.Errorf("failed to scale: %w", err)
		}
		if msg != nil {
			last = msg.MessageID
			if err := l.Client.DeleteMessage(context.WithoutCancel(ctx), msg.MessageID); err != nil {
				return fmt.Errorf("failed to delete the message %d: %w", msg.MessageID, err)
			}
			if a, ok := l.Scaler.(Acker); ok {
				a.Acked(msg)
			}
		}
	}
}

type result struct {
	msg *scaleset.RunnerScaleSetMessage
	err error
}

// poll runs one GetMessage. polled is false when the loop cancelled it for a
// changed advertised value and it brought nothing back. Run closes the poll
// for the Watch.
func (l *Loop) poll(ctx context.Context, last, advertised int, read uint64) (*scaleset.RunnerScaleSetMessage, bool, error) {
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if l.Watch != nil {
		pollCtx = withWire(pollCtx, l.Watch.PollOnWire, func() string { return l.Client.Session().MessageQueueURL })
	}
	done := make(chan result, 1)
	l.opened(read)
	go func() {
		m, err := l.Client.GetMessage(pollCtx, last, advertised)
		done <- result{m, err}
	}()
	var window <-chan time.Time
	for {
		select {
		case r := <-done:
			return r.msg, true, r.err
		case <-ctx.Done():
			cancel()
			<-done
			return nil, true, ctx.Err()
		case <-l.Changes:
			if window == nil {
				window = time.After(l.coalesce())
			}
		case <-window:
			window = nil
			if v, now := l.wire(); v == advertised {
				l.opened(now) // the open poll carries the current value
				continue
			}
			cancel()
			r := <-done
			l.Stats.RePolls.Add(1)
			// Only a poll this cancel ended is dropped; a result that
			// completed meanwhile (a message, an idle answer, a 429 or 5xx)
			// is handled as any other.
			if r.msg == nil && errors.Is(r.err, context.Canceled) && ctx.Err() == nil {
				return nil, false, nil
			}
			return r.msg, true, r.err
		}
	}
}

// wire is the advertised value as GetMessage carries it: [0, MaxInt32], and
// 0 while draining; read is the mark of the Advertised read.
func (l *Loop) wire() (n int, read uint64) {
	v, read := l.Advertised()
	if l.draining() {
		return 0, read
	}
	return min(max(v, 0), math.MaxInt32), read
}

func (l *Loop) draining() bool { return l.Draining != nil && l.Draining() }

func (l *Loop) opened(read uint64) {
	if l.Watch != nil {
		l.Watch.PollOpen(read)
	}
}

func (l *Loop) closed(ok bool) {
	if l.Watch != nil {
		l.Watch.PollClosed(ok)
	}
}

var serverError = regexp.MustCompile(`status="5\d\d`)

func (l *Loop) count(err error) {
	var rl *scaleset.RateLimitError
	switch {
	case errors.As(err, &rl):
		l.Stats.RateLimited.Add(1)
	case serverError.MatchString(err.Error()):
		l.Stats.ServerErrors.Add(1)
	}
}
