package slots

// Pins the grant's commit: after the marker is written, the broker re-reads
// everything the grant binds to (the scope's inode, the peer still in it,
// "populated 1", the limits, the scope's age, then the off switch) and an
// exit, a replacement, raised limits, an old scope or the off switch leaves
// no marker and no lease (Codex r2 P2-1, P2-3; item 8: the root reaper's
// 5-minute kill of a scope with no marker). A committing grant is counted
// in `state` (P2-3), and a grant sweeps at once (P2-1).

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// afterMarker runs f once the claim's marker is written, before its commit.
func afterMarker(t *testing.T, f func()) {
	closeMarker = func(fl *os.File) error { err := fl.Close(); f(); return err }
	t.Cleanup(func() { closeMarker = (*os.File).Close })
}

func TestTheCommitChecksTheLiveScope(t *testing.T) {
	for _, tt := range []struct {
		name, want string
		change     func(f *fixture)
	}{
		{"emptied", "busy no-scope", func(f *fixture) { f.populate(scopePath("r1"), false) }},
		{"peer left", "busy no-scope", func(f *fixture) { f.peer(100, scopePath("other")) }},
		{"limits raised", "busy no-limits", func(f *fixture) { f.write(scopePath("r1"), "cpu.max", "max 100000\n") }},
		{"no populated line", "busy no-scope", func(f *fixture) { f.write(scopePath("r1"), "cgroup.events", "frozen 0\n") }},
		{"off file", "busy off", func(f *fixture) {
			if err := os.WriteFile(f.opts.OffFile, nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}},
		{"nothing", "granted", func(*fixture) {}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, 2).ready()
			p := f.run("r1", 100)
			afterMarker(t, func() { tt.change(f) })
			got := f.claim("r1", p)
			if got != tt.want {
				t.Fatalf("%s after the marker: %q, want %q", tt.name, got, tt.want)
			}
			if tt.want != "granted" && (f.b.Snapshot().InUse != 0 || f.marker("r1")) {
				t.Fatalf("%s: %+v marker %v; want nothing held, no marker", tt.name, f.b.Snapshot(), f.marker("r1"))
			}
		})
	}
}

// A holder that exits while the root check runs leaves an empty scope; the
// commit refuses it. Control: TestTheCommitChecksTheLiveScope/nothing.
func TestAnExitDuringTheCheckIsRefused(t *testing.T) {
	f := newFixture(t, 2).ready()
	p := f.run("r1", 100)
	f.check.onCheck = func() { f.populate(scopePath("r1"), false) }
	if got := f.claim("r1", p); got != "busy no-scope" || f.b.Snapshot().InUse != 0 || f.marker("r1") {
		t.Fatalf("exit during the check: %q %+v marker %v", got, f.b.Snapshot(), f.marker("r1"))
	}
}

// A claim paused in the checker fails once the off file appears.
func TestTheOffSwitchIsCheckedAtTheCommit(t *testing.T) {
	f := newFixture(t, 2).ready()
	p := f.run("r1", 100)
	f.check.onCheck = func() {
		if err := os.WriteFile(f.opts.OffFile, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.claim("r1", p); got != "busy off" || f.b.Snapshot().InUse != 0 || f.marker("r1") {
		t.Fatalf("off during the check: %q %+v marker %v", got, f.b.Snapshot(), f.marker("r1"))
	}
}

// While a grant commits, `state` already counts it (the quiet check before a
// rollback reads dvitest_in_use).
func TestACommittingGrantIsCounted(t *testing.T) {
	f := newFixture(t, 2).ready()
	p := f.run("r1", 100)
	var state string
	afterMarker(t, func() { state = f.pool.State() })
	if got := f.claim("r1", p); got != "granted" {
		t.Fatal(got)
	}
	if fields := strings.Fields(state); len(fields) != 4 || fields[2] != "1" {
		t.Fatalf("state while committing %q, want dvitest_in_use 1", state)
	}
}

// A scope older than 120 s is no new run's: the root reaper kills a scope
// with no marker 5 min after first sight, so a late claim could commit a
// marker for a scope about to be killed. Control: 5 s old -> granted.
func TestAnOldScopeIsNoScope(t *testing.T) {
	for _, age := range []time.Duration{121 * time.Second, 5 * time.Second} {
		f := newFixture(t, 2, func(o *Options) { o.Now = func() time.Time { return time.Now().Add(age) } }).ready()
		got := f.claim("r1", f.run("r1", 100))
		if age > 120*time.Second && (got != "busy no-scope" || f.b.Snapshot().InUse != 0 || f.marker("r1")) {
			t.Fatalf("a 121 s old scope: %q %+v marker %v; want busy no-scope, nothing held", got, f.b.Snapshot(), f.marker("r1"))
		}
		if age <= 120*time.Second && got != "granted" {
			t.Fatalf("control: a 5 s old scope: %q", got)
		}
	}
}

// A grant sweeps at once, not only on the next tick or event: a scope that
// emptied right after the commit frees its slot. Sweep every hour here.
func TestAGrantSweepsAtOnce(t *testing.T) {
	f := newFixture(t, 1, func(o *Options) { o.SweepEvery = time.Hour }).ready()
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatal(got)
	}
	f.populate(scopePath("r1"), false) // before Run reads the grant's wake
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.pool.Run(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for f.b.Snapshot().DVitestInUse != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the grant's wake must sweep: the emptied scope still holds its slot")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
