package controller

// Pins that the 10-minute expiry never sees the supersede handoff half
// done (Codex r7 P2-2): fresh statistics that confirm a speculative
// acquisition just before its limit move it to superseded, and the desired
// count that counts it comes later in the same message. A publish in that
// window, by the expiry timer or by anything else (a lease release), must
// not expire it: a claim stays busy ci-waiting. Fresh statistics that
// confirm zero jobs let the claim through once applied. A handoff that
// ends without its desired count (a draining set) still expires the job.

import (
	"context"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/ysya/runscaler/internal/capacity"
)

func TestTheExpiryNeverSeesTheSupersedeHandoffHalfDone(t *testing.T) {
	for _, tc := range []struct {
		name     string
		assigned int
		publish  string // what publishes in the handoff window
	}{
		{"the expiry timer, the statistics confirm the job", 1, "timer"},
		{"a lease release, the statistics confirm the job", 1, "release"},
		{"control: the expiry timer, the statistics confirm none", 0, "timer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, s, h, acq, ft, start := newExpiryHandler(t)
			if err := h.Scale(context.Background(), offer7()); err == nil {
				t.Fatal("want the acquire error")
			}
			acq.err = nil
			ft.advanceTo(start.Add(acquiredMaxAge - time.Second))
			var during capacity.Busy
			reached := false
			s.inHandoff = func() {
				s.inHandoff = nil
				switch tc.publish {
				case "timer":
					ft.advanceTo(start.Add(acquiredMaxAge))
				case "release":
					ft.clk.set(start.Add(acquiredMaxAge))
					s.publishDemand(false)
				}
				during, reached = claim(b), true
			}
			if err := h.Scale(context.Background(), initialMessage(tc.assigned)); err != nil {
				t.Fatal(err)
			}
			if !reached {
				t.Fatal("the handoff window was never reached")
			}
			ft.advanceTo(start.Add(acquiredMaxAge))
			after := claim(b)
			if tc.assigned == 0 {
				if after != "granted" {
					t.Fatalf("control: fresh statistics confirm no job, a claim got %q once applied, want granted", after)
				}
				return
			}
			if during != capacity.BusyCIWaiting {
				t.Fatalf("a claim inside the handoff window got %q, want ci-waiting: the confirmed job was dropped", during)
			}
			// The confirmed job's held start may hold the slot for a moment.
			if after == "granted" {
				t.Fatal("after the handoff a claim was granted: the job the statistics confirm still waits")
			}
		})
	}
}

// A handoff whose desired count is never applied (a draining set skips it)
// still lets the job expire when the handoff ends.
func TestAHandoffWithoutItsDesiredCountStillExpires(t *testing.T) {
	b, s, h, _, ft, start := newExpiryHandler(t)
	if err := h.Scale(context.Background(), offer7()); err == nil {
		t.Fatal("want the acquire error")
	}
	s.draining.Store(true)
	s.inHandoff = func() {
		s.inHandoff = nil
		ft.advanceTo(start.Add(acquiredMaxAge))
	}
	msg := &scaleset.RunnerScaleSetMessage{MessageID: 2, Statistics: stats(0)}
	if err := h.Scale(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	if got := claim(b); got != "granted" {
		t.Fatalf("after a handoff with no desired count, past the age limit, a claim got %q, want granted", got)
	}
	if n := ft.live(); n != 0 {
		t.Errorf("%d expiry timers live once the job expired, want 0", n)
	}
}
