package slots

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ysya/runscaler/internal/capacity"
)

const (
	slotCPU = "800000 100000"
	slotMem = "12884901888"
	uid     = 1001
)

type tree struct {
	t  *testing.T
	fs FS
}

func newTree(t *testing.T) *tree {
	root := t.TempDir()
	tr := &tree{t: t, fs: FS{CgroupRoot: filepath.Join(root, "cg"), ProcRoot: filepath.Join(root, "proc")}}
	return tr
}

func scopePath(runID string) string {
	return fmt.Sprintf("/user.slice/user-%d.slice/user@%d.service/app.slice/dvt-%s.scope", uid, uid, runID)
}

func (tr *tree) write(rel, name, body string) {
	tr.t.Helper()
	dir := filepath.Join(tr.fs.CgroupRoot, rel)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		tr.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		tr.t.Fatal(err)
	}
}

// scope makes a dvt-<run-id>.scope with limits and a populated state.
func (tr *tree) scope(runID string, populated bool, cpu, mem string) string {
	rel := scopePath(runID)
	tr.populate(rel, populated)
	tr.write(rel, "cpu.max", cpu+"\n")
	tr.write(rel, "memory.max", mem+"\n")
	return rel
}

func (tr *tree) populate(rel string, on bool) {
	n := 0
	if on {
		n = 1
	}
	tr.write(rel, "cgroup.events", fmt.Sprintf("populated %d\nfrozen 0\n", n))
}

// remove makes a scope's cgroup disappear (as systemd does).
func (tr *tree) remove(rel string) {
	tr.t.Helper()
	dir := filepath.Join(tr.fs.CgroupRoot, rel)
	if err := os.Rename(dir, filepath.Join(tr.t.TempDir(), "gone")); err != nil {
		tr.t.Fatal(err)
	}
}

func (tr *tree) peer(pid int, cgroup string) Peer {
	tr.t.Helper()
	dir := filepath.Join(tr.fs.ProcRoot, fmt.Sprint(pid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		tr.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup"), []byte("0::"+cgroup+"\n"), 0o644); err != nil {
		tr.t.Fatal(err)
	}
	return Peer{PID: pid, UID: uid}
}

type fakeChecker struct {
	mu      sync.Mutex
	answer  map[string]string
	block   bool
	calls   int
	onCheck func()
}

func (c *fakeChecker) Check(ctx context.Context, runID string) (string, error) {
	c.mu.Lock()
	c.calls++
	a, ok := c.answer[runID]
	block, hook := c.block, c.onCheck
	c.mu.Unlock()
	if hook != nil {
		hook()
	}
	if block {
		<-ctx.Done()
		return "", ctx.Err()
	}
	if !ok {
		return "", ErrNoUnit
	}
	return a, nil
}

type fixture struct {
	*tree
	b       *capacity.Broker
	ci      *capacity.Allocator
	check   *fakeChecker
	granted string
	pool    *Pool
	opts    Options
}

func newFixture(t *testing.T, limit int, mutate ...func(*Options)) *fixture {
	tr := newTree(t)
	f := &fixture{tree: tr, b: capacity.NewBroker(limit), check: &fakeChecker{answer: map[string]string{}}, granted: filepath.Join(t.TempDir(), "granted")}
	if err := os.Mkdir(f.granted, 0o700); err != nil {
		t.Fatal(err)
	}
	f.ci = f.b.Register("ci", 0)
	f.opts = Options{Broker: f.b, FS: tr.fs, Checker: f.check, GrantedDir: f.granted, OffFile: filepath.Join(t.TempDir(), "dvitest-off"),
		LeaseMax: 90 * time.Minute, SlotCPUs: 8, SlotMemoryMiB: 12288, Logger: slog.New(slog.DiscardHandler)}
	for _, m := range mutate {
		m(&f.opts)
	}
	f.pool = New(f.opts)
	return f
}

// ready marks every CI set's first demand read, as after the first poll.
func (f *fixture) ready() *fixture {
	f.ci.SetDemand(0)
	return f
}

// run makes a real-looking run: a populated, slot-sized unit scope the check knows.
func (f *fixture) run(runID string, pid int) Peer {
	rel := f.scope(runID, true, slotCPU, slotMem)
	f.check.mu.Lock()
	f.check.answer[runID] = rel
	f.check.mu.Unlock()
	return f.peer(pid, rel)
}

func (f *fixture) claim(runID string, p Peer) string {
	return f.pool.Claim(context.Background(), runID, p)
}

func (f *fixture) marker(runID string) bool {
	_, err := os.Stat(filepath.Join(f.granted, runID))
	return err == nil
}

func TestClaimGrantedWritesMarker(t *testing.T) {
	f := newFixture(t, 2).ready()
	p := f.run("r1", 100)
	if got := f.claim("r1", p); got != "granted" {
		t.Fatalf("claim = %q", got)
	}
	b, err := os.ReadFile(filepath.Join(f.granted, "r1"))
	if err != nil {
		t.Fatal(err)
	}
	ino, _ := f.fs.inode(scopePath("r1"))
	if string(b) != string(FormatMarker(scopePath("r1"), ino)) {
		t.Fatalf("marker %q", b)
	}
	if s := f.b.Snapshot(); s.DVitestInUse != 1 {
		t.Fatalf("snapshot %+v", s)
	}
}

func TestClaimYieldsToCIDemand(t *testing.T) {
	f := newFixture(t, 2).ready()
	f.ci.SetDemand(1)
	if got := f.claim("r1", f.run("r1", 100)); got != "busy ci-waiting" {
		t.Fatalf("CI demand: %q", got)
	}
	f.ci.SetDemand(0)
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatalf("control: %q", got)
	}
}

func TestClaimFull(t *testing.T) {
	f := newFixture(t, 1).ready()
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatal(got)
	}
	if got := f.claim("r2", f.run("r2", 101)); got != "busy full" {
		t.Fatalf("all busy: %q", got)
	}
	if f.marker("r2") {
		t.Fatal("a refused claim left a marker")
	}
}

func TestClaimOff(t *testing.T) {
	f := newFixture(t, 2, func(o *Options) { o.Off = true }).ready()
	if got := f.claim("r1", f.run("r1", 100)); got != "busy off" {
		t.Fatalf("dvitest = off: %q", got)
	}
	if f.pool.State() != "off" {
		t.Fatalf("state %q", f.pool.State())
	}
	g := newFixture(t, 2).ready()
	if err := os.WriteFile(g.opts.OffFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if got := g.claim("r1", g.run("r1", 100)); got != "busy off" {
		t.Fatalf("off file: %q", got)
	}
	if err := os.Remove(g.opts.OffFile); err != nil {
		t.Fatal(err)
	}
	if got := g.claim("r1", g.run("r1", 100)); got != "granted" {
		t.Fatalf("control: off file gone -> %q", got)
	}
}

func TestOffFileStatErrorIsOff(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads through 000")
	}
	locked := filepath.Join(t.TempDir(), "locked")
	if err := os.Mkdir(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
	f := newFixture(t, 2, func(o *Options) { o.OffFile = filepath.Join(locked, "dvitest-off") }).ready()
	if got := f.claim("r1", f.run("r1", 100)); got != "busy off" {
		t.Fatalf("an unreadable off file must read as off: %q", got)
	}
}

func TestClaimHeld(t *testing.T) {
	f := newFixture(t, 3).ready()
	p := f.run("r1", 100)
	if got := f.claim("r1", p); got != "granted" {
		t.Fatal(got)
	}
	if got := f.claim("r1", p); got != "busy held" {
		t.Fatalf("second claim of one run-id: %q", got)
	}
	f.populate(scopePath("r1"), false)
	f.pool.Sweep()
	f.populate(scopePath("r1"), true)
	if got := f.claim("r1", p); got != "granted" {
		t.Fatalf("control: its scope emptied, then a new claim: %q", got)
	}
}

func TestClaimNoLimits(t *testing.T) {
	for _, tt := range []struct {
		cpu, mem, want string
	}{
		{"max 100000", slotMem, "busy no-limits"},
		{slotCPU, "max", "busy no-limits"},
		{"900000 100000", slotMem, "busy no-limits"},
		{slotCPU, "12884901889", "busy no-limits"},
		{"", slotMem, "busy no-limits"},
		{slotCPU, slotMem, "granted"},
		{"400000 100000", "1073741824", "granted"},
	} {
		f := newFixture(t, 2).ready()
		p := f.run("r1", 100)
		f.write(scopePath("r1"), "cpu.max", tt.cpu)
		f.write(scopePath("r1"), "memory.max", tt.mem)
		if got := f.claim("r1", p); got != tt.want {
			t.Errorf("cpu %q mem %q: %q, want %q", tt.cpu, tt.mem, got, tt.want)
		}
	}
}

func TestClaimNoScope(t *testing.T) {
	f := newFixture(t, 2).ready()
	p := f.run("r1", 100)
	for _, tt := range []struct {
		name  string
		runID string
		peer  Peer
	}{
		{"another run's scope", "r2", p},
		{"plain slice", "r1", f.peer(101, fmt.Sprintf("/user.slice/user-%d.slice/session-3.scope", uid))},
		{"another user's manager", "r1", f.peer(102, "/user.slice/user-1002.slice/user@1002.service/app.slice/dvt-r1.scope")},
		{"system slice", "r1", f.peer(103, "/system.slice/dvt-r1.scope")},
		{"bad run-id", "R1", p},
		{"run-id with a slash", "../r1", p},
		{"long run-id", strings.Repeat("a", 65), p},
		{"peer uid not the path's", "r1", Peer{PID: 100, UID: 1002}},
		{"no proc entry", "r1", Peer{PID: 999, UID: uid}},
	} {
		if got := f.claim(tt.runID, tt.peer); got != "busy no-scope" {
			t.Errorf("%s: %q", tt.name, got)
		}
	}
	if got := f.claim("r1", p); got != "granted" {
		t.Fatalf("control: right scope -> %q", got)
	}
}

func TestClaimMkdirScopeIsNoScope(t *testing.T) {
	f := newFixture(t, 2).ready()
	rel := f.scope("x", true, slotCPU, slotMem)
	p := f.peer(100, rel)
	if got := f.claim("x", p); got != "busy no-scope" {
		t.Fatalf("a mkdir-made dvt-x.scope (check answers none): %q", got)
	}
	f.check.answer["x"] = "/user.slice/user-1001.slice/user@1001.service/app.slice/dvt-other.scope"
	if got := f.claim("x", p); got != "busy no-scope" {
		t.Fatalf("check names another cgroup: %q", got)
	}
	f.check.answer["x"] = rel
	if got := f.claim("x", p); got != "granted" {
		t.Fatalf("control: the unit's own cgroup -> %q", got)
	}
}

func TestClaimCheckSilentIsUnknown(t *testing.T) {
	f := newFixture(t, 2, func(o *Options) { o.CheckTimeout = 50 * time.Millisecond }).ready()
	p := f.run("r1", 100)
	f.check.block = true
	start := time.Now()
	if got := f.claim("r1", p); got != "busy unknown" {
		t.Fatalf("silent check: %q", got)
	}
	if time.Since(start) > time.Second {
		t.Fatal("the check limit was not applied")
	}
	if f.b.Snapshot().InUse != 0 || f.marker("r1") {
		t.Fatal("no slot and no marker without an answer")
	}
}

func TestCheckTimeoutDefaultIsFiveSeconds(t *testing.T) {
	f := newFixture(t, 2)
	if got := f.pool.checkTimeout(); got != 5*time.Second {
		t.Fatalf("check limit %v, want 5s", got)
	}
}

func TestClaimMarkerFailureIsUnknown(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes through 0500")
	}
	f := newFixture(t, 2).ready()
	p := f.run("r1", 100)
	if err := os.Chmod(f.granted, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(f.granted, 0o700) })
	if got := f.claim("r1", p); got != "busy unknown" {
		t.Fatalf("marker create failed: %q", got)
	}
	if s := f.b.Snapshot(); s.InUse != 0 {
		t.Fatalf("a failed marker must take no slot: %+v", s)
	}
	_ = os.Chmod(f.granted, 0o700)
	if got := f.claim("r1", p); got != "granted" {
		t.Fatalf("control: dir writable -> %q", got)
	}
}

func TestSlotFreesOnEmptyGoneReplacedNotOnUnreadable(t *testing.T) {
	for _, tt := range []struct {
		name  string
		act   func(t *testing.T, f *fixture, rel string)
		frees bool
	}{
		{"holder exited, scope populated", func(*testing.T, *fixture, string) {}, false},
		{"empty", func(_ *testing.T, f *fixture, rel string) { f.populate(rel, false) }, true},
		{"gone", func(_ *testing.T, f *fixture, rel string) { f.remove(rel) }, true},
		{"replaced", func(_ *testing.T, f *fixture, rel string) { f.remove(rel); f.scope("r1", true, slotCPU, slotMem) }, true},
		{"events unreadable", func(t *testing.T, f *fixture, rel string) {
			if os.Getuid() == 0 {
				t.Skip("root reads through 000")
			}
			if err := os.Chmod(filepath.Join(f.fs.CgroupRoot, rel, "cgroup.events"), 0o000); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"events garbled", func(_ *testing.T, f *fixture, rel string) { f.write(rel, "cgroup.events", "frozen 0\n") }, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, 1).ready()
			if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
				t.Fatal(got)
			}
			waiting := make(chan error, 1)
			go func() {
				l, err := f.ci.Acquire(context.Background())
				if err == nil {
					l.Release()
				}
				waiting <- err
			}()
			tt.act(t, f, scopePath("r1"))
			f.pool.Sweep()
			freed := f.b.Snapshot().DVitestInUse == 0
			if freed != tt.frees {
				t.Fatalf("freed=%v, want %v", freed, tt.frees)
			}
			if f.marker("r1") == tt.frees {
				t.Fatalf("marker present=%v after freed=%v", f.marker("r1"), freed)
			}
			if tt.frees {
				select {
				case <-waiting:
				case <-time.After(time.Second):
					t.Fatal("the queued CI waiter was not served")
				}
			}
		})
	}
}

// Run frees a slot on its sweep once the scope empties (and, on Linux,
// sooner, on the cgroup event). The sweep is short here; the 5 s default
// is TestSweepEveryDefaultIsFiveSeconds. The deadline is wide: a busy host
// must not read as a miss.
func TestRunFreesOnItsSweep(t *testing.T) {
	f := newFixture(t, 1, func(o *Options) { o.SweepEvery = 50 * time.Millisecond }).ready()
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatal(got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.pool.Run(ctx)
	f.populate(scopePath("r1"), false)
	deadline := time.Now().Add(10 * time.Second)
	for f.b.Snapshot().DVitestInUse != 0 {
		if time.Now().After(deadline) {
			t.Fatal("slot not freed after the scope emptied")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSweepEveryDefaultIsFiveSeconds(t *testing.T) {
	if got := newFixture(t, 1).pool.sweepEvery(); got != 5*time.Second {
		t.Fatalf("sweep every %v, want 5s", got)
	}
}

func TestLimitsRaisedLaterAreFlagged(t *testing.T) {
	f := newFixture(t, 2).ready()
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatal(got)
	}
	f.pool.CheckLimits()
	if f.pool.Health().DVitestOverLimit != 0 {
		t.Fatal("control: slot-sized -> no flag")
	}
	f.write(scopePath("r1"), "cpu.max", "1600000 100000")
	f.pool.CheckLimits()
	if f.pool.Health().DVitestOverLimit != 1 {
		t.Fatal("limits raised after the grant must flag dvitest_over_limit")
	}
	if f.b.Snapshot().DVitestInUse != 1 {
		t.Fatal("a flag only: the slot stays")
	}
}

func TestLimitsEveryDefaultIsSixtySeconds(t *testing.T) {
	if got := newFixture(t, 1).pool.limitsEvery(); got != time.Minute {
		t.Fatalf("limits re-read every %v, want 60s", got)
	}
}

func TestPastLeaseMaxIsFlaggedNotFreed(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	f := newFixture(t, 2, func(o *Options) { o.Now = func() time.Time { return clock() }; o.LeaseMax = time.Minute }).ready()
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatal(got)
	}
	f.pool.CheckLimits()
	if f.pool.Health().DVitestOverTime != 0 {
		t.Fatal("control: young lease")
	}
	later := now.Add(61 * time.Second)
	clock = func() time.Time { return later }
	f.pool.CheckLimits()
	f.pool.Sweep()
	if h := f.pool.Health(); h.DVitestOverTime != 1 || h.DVitestInUse != 1 {
		t.Fatalf("past lease-max: flagged and NOT freed, got %+v", h)
	}
}

func TestStateAnswers(t *testing.T) {
	f := newFixture(t, 4).ready()
	f.ci.SetDemand(2)
	if got := f.pool.State(); got != "0 2 0 4" {
		t.Fatalf("state %q", got)
	}
	f.ci.SetDemand(0)
	f.claim("r1", f.run("r1", 100))
	if got := f.pool.State(); got != "1 0 1 4" {
		t.Fatalf("state %q", got)
	}
}

func TestDrainingRefusesClaims(t *testing.T) {
	f := newFixture(t, 2).ready()
	p := f.run("r1", 100)
	f.pool.SetDraining()
	if got := f.claim("r1", p); got != "busy draining" {
		t.Fatalf("draining: %q", got)
	}
	if f.check.calls != 0 {
		t.Fatal("a draining pool must not ask the root check")
	}
	g := newFixture(t, 2).ready()
	q := g.run("r1", 100)
	g.check.onCheck = g.pool.SetDraining
	if got := g.claim("r1", q); got != "busy draining" || g.b.Snapshot().InUse != 0 {
		t.Fatalf("a drain that starts during the check: %q", got)
	}
}

func TestRecoverReservesMarkedPopulatedScopes(t *testing.T) {
	f := newFixture(t, 2)
	keep := f.scope("keep", true, slotCPU, slotMem)
	empty := f.scope("empty", false, slotCPU, slotMem)
	other := f.scope("other", true, slotCPU, slotMem)
	unreadable := f.scope("unread", true, slotCPU, slotMem)
	for runID, rel := range map[string]string{"keep": keep, "empty": empty, "unread": unreadable} {
		ino, err := f.fs.inode(rel)
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteMarker(f.granted, runID, rel, ino); err != nil {
			t.Fatal(err)
		}
	}
	ino, _ := f.fs.inode(other)
	if err := WriteMarker(f.granted, "other", other, ino+1); err != nil {
		t.Fatal(err)
	}
	if err := WriteMarker(f.granted, "gone", scopePath("gone"), 7); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.granted, "junk"), []byte("not a marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	if os.Getuid() != 0 {
		if err := os.Chmod(filepath.Join(f.fs.CgroupRoot, unreadable, "cgroup.events"), 0o000); err != nil {
			t.Fatal(err)
		}
	}
	f.scope("nomarker", true, slotCPU, slotMem)
	if err := f.pool.Recover(); err != nil {
		t.Fatal(err)
	}
	for runID, want := range map[string]bool{"keep": true, "unread": true, "empty": false, "other": false, "gone": false} {
		if f.marker(runID) != want {
			t.Errorf("marker %s present=%v, want %v", runID, f.marker(runID), want)
		}
	}
	if s := f.b.Snapshot(); s.InUse != 2 || s.DVitestInUse != 2 {
		t.Fatalf("reserved %+v, want 2 (keep + unreadable)", s)
	}
	if h := f.pool.Health(); h.DVitestUnclaimed != 2 {
		t.Fatalf("unclaimed %d, want 2: nomarker, and other (its marker named another inode)", h.DVitestUnclaimed)
	}
	if got := f.claim("keep", f.peer(100, keep)); got != "busy starting" {
		t.Fatalf("before the first demand read: %q", got)
	}
	if got := f.pool.State(); got != "2 0 2 2" {
		t.Fatalf("state answers at once with the reserved slots: %q", got)
	}
}

func TestStartingUntilEverySetRead(t *testing.T) {
	for _, demand := range []int{0, 1} {
		f := newFixture(t, 2)
		other := f.b.Register("other", 0)
		p := f.run("r1", 100)
		if got := f.claim("r1", p); got != "busy starting" {
			t.Fatalf("no read yet: %q", got)
		}
		f.ci.SetDemand(demand)
		if got := f.claim("r1", p); got != "busy starting" {
			t.Fatalf("one set unread: %q", got)
		}
		other.SetDemand(0)
		want := "granted"
		if demand == 1 {
			want = "busy ci-waiting"
		}
		if got := f.claim("r1", p); got != want {
			t.Fatalf("after every first read, demand %d: %q, want %q", demand, got, want)
		}
	}
}

func TestRecoverSkipsSymlinkAndFifoMarkers(t *testing.T) {
	f := newFixture(t, 2)
	rel := f.scope("s1", true, slotCPU, slotMem)
	ino, _ := f.fs.inode(rel)
	elsewhere := t.TempDir()
	if err := WriteMarker(elsewhere, "real", rel, ino); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(elsewhere, "real"), filepath.Join(f.granted, "s1")); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(f.granted, "s2")
	if err := syscallMkfifo(fifo); err != nil {
		t.Fatal(err)
	}
	w, err := os.OpenFile(fifo, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Write(FormatMarker(rel, ino)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.pool.Recover() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a FIFO marker hung the start")
	}
	if s := f.b.Snapshot(); s.DVitestInUse != 0 {
		t.Fatalf("a symlink or FIFO marker reserved a slot: %+v", s)
	}
	if err := WriteMarker(f.granted, "s3", rel, ino); err != nil {
		t.Fatal(err)
	}
	g := New(f.opts)
	if err := g.Recover(); err != nil || f.b.Snapshot().DVitestInUse != 1 {
		t.Fatalf("control: a regular marker reserves: %v %+v", err, f.b.Snapshot())
	}
}

// A scope path so long that its marker record would pass 256 bytes: the
// claim is refused before anything is held, and no marker is left.
func TestClaimWhoseMarkerWouldBeOverLongIsUnknown(t *testing.T) {
	for _, long := range []bool{true, false} {
		f := newFixture(t, 2).ready()
		rel := scopePath("r1")
		if long {
			rel = fmt.Sprintf("/user.slice/user-%d.slice/user@%d.service/%s/dvt-r1.scope", uid, uid, strings.Repeat("n.slice/", 25))
		}
		f.populate(rel, true)
		f.write(rel, "cpu.max", slotCPU)
		f.write(rel, "memory.max", slotMem)
		f.check.answer["r1"] = rel
		got := f.claim("r1", f.peer(100, rel))
		if long {
			if got != "busy unknown" || f.b.Snapshot().InUse != 0 || f.marker("r1") {
				t.Fatalf("over-long record: %q, %+v, marker %v; want busy unknown, nothing held, no marker", got, f.b.Snapshot(), f.marker("r1"))
			}
			continue
		}
		if got != "granted" {
			t.Fatalf("control: a normal path -> %q", got)
		}
	}
}

// A grant whose marker cannot be finished takes no slot.
func TestClaimMarkerCloseFailureReleases(t *testing.T) {
	f := newFixture(t, 2).ready()
	closeMarker = func(f *os.File) error { _ = f.Close(); return fmt.Errorf("injected") }
	t.Cleanup(func() { closeMarker = (*os.File).Close })
	if got := f.claim("r1", f.run("r1", 100)); got != "busy unknown" || f.b.Snapshot().InUse != 0 || f.marker("r1") {
		t.Fatalf("close failed: %q %+v marker %v", got, f.b.Snapshot(), f.marker("r1"))
	}
	closeMarker = (*os.File).Close
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatalf("control: %q", got)
	}
}

// Recover fails closed on a marker it cannot read: it keeps the marker,
// reserves a slot and flags it; the slot frees once the marker reads again
// and its scope is empty, or once the marker is gone.
func TestRecoverReservesAnUnreadableMarker(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads through 000")
	}
	f := newFixture(t, 2)
	rel := f.scope("u1", false, slotCPU, slotMem)
	ino, _ := f.fs.inode(rel)
	if err := WriteMarker(f.granted, "u1", rel, ino); err != nil {
		t.Fatal(err)
	}
	if err := WriteMarker(f.granted, "c1", f.scope("c1", false, slotCPU, slotMem), 1); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(f.granted, "u1")
	if err := os.Chmod(marker, 0o000); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.Recover(); err != nil {
		t.Fatal(err)
	}
	if s := f.b.Snapshot(); s.DVitestInUse != 1 {
		t.Fatalf("an unreadable marker must reserve a slot: %+v", s)
	}
	if !f.marker("u1") {
		t.Fatal("an unreadable marker must stay")
	}
	if f.marker("c1") {
		t.Fatal("control: a readable marker of an empty scope goes")
	}
	if h := f.pool.Health(); h.DVitestMarkerUnreadable != 1 {
		t.Fatalf("flag %+v", h)
	}
	f.pool.Sweep()
	if f.b.Snapshot().DVitestInUse != 1 || !f.marker("u1") {
		t.Fatal("still unreadable: the slot and the marker stay")
	}
	if err := os.Chmod(marker, 0o600); err != nil {
		t.Fatal(err)
	}
	f.pool.Sweep()
	if f.b.Snapshot().DVitestInUse != 0 || f.marker("u1") || f.pool.Health().DVitestMarkerUnreadable != 0 {
		t.Fatalf("readable again, scope empty: freed, got %+v marker %v", f.b.Snapshot(), f.marker("u1"))
	}
}

func TestUnreadableMarkerFreesWhenItIsGone(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads through 000")
	}
	f := newFixture(t, 2)
	rel := f.scope("u1", true, slotCPU, slotMem)
	ino, _ := f.fs.inode(rel)
	if err := WriteMarker(f.granted, "u1", rel, ino); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(f.granted, "u1"), 0o000); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.Recover(); err != nil || f.b.Snapshot().DVitestInUse != 1 {
		t.Fatalf("reserved: %v %+v", err, f.b.Snapshot())
	}
	if err := os.Remove(filepath.Join(f.granted, "u1")); err != nil {
		t.Fatal(err)
	}
	f.pool.Sweep()
	if f.b.Snapshot().DVitestInUse != 0 {
		t.Fatal("a marker gone (ENOENT) frees its reserved slot")
	}
}

// The grant binds to one cgroup incarnation: a scope replaced at the same
// path while the claim is checked, or after its marker is written, gets no
// slot and leaves no marker.
func TestClaimBindsToOneScopeIncarnation(t *testing.T) {
	for _, when := range []string{"during the check", "after the marker", "never"} {
		t.Run(when, func(t *testing.T) {
			f := newFixture(t, 2).ready()
			p := f.run("r1", 100)
			replace := func() {
				f.remove(scopePath("r1"))
				f.scope("r1", true, slotCPU, slotMem)
			}
			switch when {
			case "during the check":
				f.check.onCheck = replace
			case "after the marker":
				closeMarker = func(fl *os.File) error { err := fl.Close(); replace(); return err }
				t.Cleanup(func() { closeMarker = (*os.File).Close })
			}
			got := f.claim("r1", p)
			if when == "never" {
				if got != "granted" {
					t.Fatalf("control: %q", got)
				}
				return
			}
			if got != "busy unknown" || f.b.Snapshot().InUse != 0 || f.marker("r1") {
				t.Fatalf("replaced %s: %q %+v marker %v; want busy unknown, nothing held, no marker", when, got, f.b.Snapshot(), f.marker("r1"))
			}
		})
	}
}

// No granted/ directory means no markers: the pool starts (CI must not stop
// for it), claims answer busy unknown and healthz flags it. Any other read
// error of the directory still stops the start.
func TestRecoverWithoutTheMarkerDirectory(t *testing.T) {
	f := newFixture(t, 2, func(o *Options) { o.GrantedDir = filepath.Join(t.TempDir(), "absent") }).ready()
	if err := f.pool.Recover(); err != nil {
		t.Fatalf("a missing granted/ must not stop the start: %v", err)
	}
	if got := f.claim("r1", f.run("r1", 100)); got != "busy unknown" || f.b.Snapshot().InUse != 0 {
		t.Fatalf("claim with no marker directory: %q %+v", got, f.b.Snapshot())
	}
	if !f.pool.Health().MarkerDirMissing {
		t.Fatal("healthz must flag the missing directory")
	}
	if err := os.Mkdir(f.pool.o.GrantedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if f.pool.Health().MarkerDirMissing {
		t.Fatal("control: the directory is back -> no flag")
	}
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatalf("control: directory back -> %q", got)
	}
	if os.Getuid() == 0 {
		return
	}
	locked := filepath.Join(t.TempDir(), "locked")
	if err := os.Mkdir(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
	g := newFixture(t, 2, func(o *Options) { o.GrantedDir = locked })
	if err := g.pool.Recover(); err == nil {
		t.Fatal("an unreadable granted/ (EACCES) must stop the start")
	}
}

// The hold after a freed slot shows in `state` as a waiter, in exactly the
// four fields dvitest parses.
func TestStateShowsTheHoldAsAWaiter(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	f := newFixture(t, 2).ready()
	f.b.SetClock(func() time.Time { return now })
	f.b.SetHold(20*time.Second, 120*time.Second)
	if got := f.claim("r1", f.run("r1", 100)); got != "granted" {
		t.Fatal(got)
	}
	f.populate(scopePath("r1"), false)
	f.pool.Sweep()
	_, read := f.ci.AdvertisedFrom(zeroOwn, 1)
	f.ci.PollOpen(read) // the CI set polls with the freed slot
	f.ci.PollOnWire(true)
	now = now.Add(19 * time.Second)
	state := f.pool.State()
	if fields := strings.Fields(state); len(fields) != 4 || fields[1] == "0" {
		t.Fatalf("inside the hold: state %q, want 4 fields and waiters >= 1", state)
	}
	if got := f.claim("r2", f.run("r2", 101)); got != "busy ci-waiting" {
		t.Fatalf("inside the hold: claim %q", got)
	}
	now = now.Add(time.Second)
	if got := f.pool.State(); got != "0 0 0 2" {
		t.Fatalf("control: after the hold, no demand: state %q", got)
	}
}

// zeroOwn is a set with no runners of its own, for AdvertisedFrom.
func zeroOwn() int { return 0 }
