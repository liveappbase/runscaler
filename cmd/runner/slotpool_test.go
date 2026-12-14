package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ysya/runscaler/internal/capacity"
	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/provider"
	"github.com/ysya/runscaler/internal/slots"
)

type mapChecker map[string]string

func (m mapChecker) Check(_ context.Context, runID string) (string, error) {
	if p, ok := m[runID]; ok {
		return p, nil
	}
	return "", slots.ErrNoUnit
}

type poolFixture struct {
	t       *testing.T
	fs      slots.FS
	sc      config.SlotsConfig
	checker mapChecker
}

func newPoolFixture(t *testing.T) *poolFixture {
	t.Helper()
	run, err := os.MkdirTemp("/tmp", "rsslot")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		entries, _ := os.ReadDir(filepath.Join(run, "granted"))
		for _, e := range entries {
			_ = os.Remove(filepath.Join(run, "granted", e.Name()))
		}
		_ = os.Remove(filepath.Join(run, "granted"))
		_ = os.Remove(filepath.Join(run, "broker.sock"))
		_ = os.Remove(run)
	})
	if err := os.Mkdir(filepath.Join(run, "granted"), 0o700); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	return &poolFixture{t: t, fs: slots.FS{CgroupRoot: filepath.Join(root, "cg"), ProcRoot: filepath.Join(root, "proc")},
		sc:      config.SlotsConfig{Socket: filepath.Join(run, "broker.sock"), SlotCPUs: 8, SlotMemoryMiB: 12288},
		checker: mapChecker{}}
}

// scope makes this test process's own dvt-<run-id>.scope, populated and
// slot-sized; marker writes its grant marker.
func (f *poolFixture) scope(runID string, marker bool) string {
	f.t.Helper()
	u := os.Getuid()
	rel := fmt.Sprintf("/user.slice/user-%d.slice/user@%d.service/app.slice/dvt-%s.scope", u, u, runID)
	dir := filepath.Join(f.fs.CgroupRoot, rel)
	for name, body := range map[string]string{"cgroup.events": "populated 1\n", "cpu.max": "800000 100000\n", "memory.max": "12884901888\n"} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			f.t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			f.t.Fatal(err)
		}
	}
	proc := filepath.Join(f.fs.ProcRoot, fmt.Sprint(os.Getpid()))
	if err := os.MkdirAll(proc, 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(proc, "cgroup"), []byte("0::"+rel+"\n"), 0o644); err != nil {
		f.t.Fatal(err)
	}
	f.checker[runID] = rel
	if marker {
		info, err := os.Stat(dir)
		if err != nil {
			f.t.Fatal(err)
		}
		if err := slots.WriteMarker(f.sc.GrantedDir(), runID, rel, inodeOf(info)); err != nil {
			f.t.Fatal(err)
		}
	}
	return rel
}

func (f *poolFixture) ask(line string) string {
	f.t.Helper()
	c, err := net.DialTimeout("unix", f.sc.Socket, time.Second)
	if err != nil {
		return "no socket: " + err.Error()
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(c, line+"\n")
	b, _ := io.ReadAll(c)
	return strings.TrimSuffix(string(b), "\n")
}

func (f *poolFixture) start(ctx context.Context, b *capacity.Broker) *slotPool {
	f.t.Helper()
	sp, err := startSlotPool(ctx, f.sc, b, slotPoolDeps{fs: f.fs, checker: f.checker, logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(sp.close)
	return sp
}

// GitHub unreachable: no set has read demand. The socket still answers at
// once with the reserved slot, and a claim waits.
func TestSlotPoolServesBeforeAnyGitHubCall(t *testing.T) {
	for _, demand := range []int{0, 1} {
		f := newPoolFixture(t)
		f.scope("kept", true)
		b := capacity.NewBroker(2)
		gate, small := b.Register("gate", 0), b.Register("small", 0)
		f.start(context.Background(), b)
		start := time.Now()
		if got := f.ask("state"); got != "1 0 1 2" {
			t.Fatalf("state %q, want the reserved slot counted", got)
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("state took over 5 s")
		}
		f.scope("new", false)
		if got := f.ask("claim new"); got != "busy starting" {
			t.Fatalf("before every first demand read: %q", got)
		}
		gate.SetDemand(demand)
		small.SetDemand(0)
		want := "granted"
		if demand == 1 {
			want = "busy ci-waiting"
		}
		if got := f.ask("claim new"); got != want {
			t.Fatalf("after the first reads, demand %d: %q, want %q", demand, got, want)
		}
	}
}

// A drain marks the pool draining; stopping it waits for no dvitest run and
// keeps the grant marker. The CI half is TestDrainWaitsForCIJobsNotForDVitest.
func TestSlotPoolDrainKeepsMarkers(t *testing.T) {
	f := newPoolFixture(t)
	f.scope("dvt", true)
	b := capacity.NewBroker(2)
	b.Register("ci", 0).SetDemand(0)
	sp := f.start(context.Background(), b)
	if b.Snapshot().DVitestInUse != 1 {
		t.Fatal("the dvitest slot is not counted")
	}
	f.scope("dvt2", false)
	if got := f.ask("claim dvt2"); got != "granted" {
		t.Fatalf("control: before the drain a claim is granted, got %q", got)
	}
	sp.drain()
	f.scope("dvt3", false)
	if got := f.ask("claim dvt3"); got != "busy draining" {
		t.Fatalf("a claim during the drain: %q", got)
	}
	closed := make(chan struct{})
	go func() { sp.close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("stopping the pool must not wait for a dvitest run")
	}
	for _, id := range []string{"dvt", "dvt2"} {
		if _, err := os.Stat(filepath.Join(f.sc.GrantedDir(), id)); err != nil {
			t.Fatalf("grant marker %s must stay: %v", id, err)
		}
	}
	if got := f.ask("state"); !strings.HasPrefix(got, "no socket") {
		t.Fatalf("a stopped pool must not answer: %q", got)
	}
}

func TestRegisterCapacityClassesAndPermits(t *testing.T) {
	host := provider.NewTartHostCoordinator(2)
	mac := &scaleSetRuntime{index: 0, config: config.ScaleSetConfig{ScaleSetName: "mac", Priority: "high"}, tart: &tartRuntime{host: host, guest: provider.TartGuestMacOS}}
	linuxVM := &scaleSetRuntime{index: 1, config: config.ScaleSetConfig{ScaleSetName: "linux-vm"}, tart: &tartRuntime{host: host, guest: provider.TartGuestLinux, guestKnown: true}}
	gate := &scaleSetRuntime{index: 2, config: config.ScaleSetConfig{ScaleSetName: "gate"}, docker: &dockerRuntime{}}
	if mac.macOSPermitFree() == nil || linuxVM.macOSPermitFree() != nil || gate.macOSPermitFree() != nil {
		t.Fatal("only a macOS-guest Tart set reads the macOS permits")
	}
	b := capacity.NewBroker(3)
	registerCapacity(b, []*scaleSetRuntime{mac, linuxVM, gate})
	hold := b.Reserve()
	mac.capacity.SetDemand(2)
	if got := gate.capacity.Advertised(0, 3); got != 0 {
		t.Fatalf("a high set that wants both free slots and has a free permit: a normal set advertises own in use only, got %d", got)
	}
	mac.capacity.SetDemand(0)
	if got := gate.capacity.Advertised(0, 3); got != 2 {
		t.Fatalf("control: no Mac demand -> free 2, got %d", got)
	}
	hold.Release()
}

func TestWireBrokerWakesPollsAndTakesPermitKicks(t *testing.T) {
	host := provider.NewTartHostCoordinator(1)
	mac := &scaleSetRuntime{index: 0, config: config.ScaleSetConfig{ScaleSetName: "mac", Priority: "high"}, tart: &tartRuntime{host: host, guest: provider.TartGuestMacOS}}
	gate := &scaleSetRuntime{index: 1, config: config.ScaleSetConfig{ScaleSetName: "gate"}, docker: &dockerRuntime{}}
	b := capacity.NewBroker(1)
	registerCapacity(b, []*scaleSetRuntime{mac, gate})
	src := &fakePermits{}
	wireBroker(b, src, []*scaleSetRuntime{mac, gate})
	if gate.changes == nil {
		t.Fatal("no change channel")
	}
	gate.capacity.SetDemand(1)
	select {
	case <-gate.changes:
	case <-time.After(time.Second):
		t.Fatal("a broker change must wake the set's poll loop")
	}
	if !host.MacOSPermitFree() {
		t.Fatal("control: the permit starts free")
	}
	if got := mac.capacity.Advertised(0, 1); got != 1 {
		t.Fatalf("control: advertised %d", got)
	}
	for len(gate.changes) > 0 {
		<-gate.changes
	}
	src.returnPermit()
	select {
	case <-gate.changes:
	case <-time.After(time.Second):
		t.Fatal("a permit return must kick the broker, which wakes the poll loops")
	}
}

type fakePermits struct{ hooks []func() }

func (f *fakePermits) OnPermitChange(h func()) { f.hooks = append(f.hooks, h) }
func (f *fakePermits) returnPermit() {
	for _, h := range f.hooks {
		h()
	}
}

// The served pool applies [slots] hold-seconds (default 20): a claim right
// after a CI slot frees waits; with hold-seconds = 0 it is granted.
func TestSlotPoolAppliesTheHold(t *testing.T) {
	for _, off := range []bool{false, true} {
		f := newPoolFixture(t)
		if off {
			zero := 0
			f.sc.HoldSeconds = &zero
		}
		b := capacity.NewBroker(2)
		ci := b.Register("ci", 0)
		ci.SetDemand(0)
		f.start(context.Background(), b)
		l, err := ci.Acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
		f.scope("new", false)
		want := "busy ci-waiting"
		if off {
			want = "granted"
		}
		if got := f.ask("claim new"); got != want {
			t.Fatalf("hold off=%v: claim right after a freed slot: %q, want %q", off, got, want)
		}
	}
}

// /healthz may ask while startup starts the pool: the pool pointer is
// published race-free (run with -race), and the status carries the pool's
// flags and the hold end.
func TestPoolHealthWhileThePoolStarts(t *testing.T) {
	f := newPoolFixture(t)
	b := capacity.NewBroker(2)
	b.Register("ci", 0).SetDemand(0)
	var ph poolHealth
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_ = ph.status(b)
			}
		}
	}()
	ph.set(f.start(context.Background(), b))
	time.Sleep(10 * time.Millisecond)
	close(stop)
	<-done
	if got := ph.status(b); got.DVitestHoldUntil != "" || got.Limit != 2 {
		t.Fatalf("control: no hold yet: %+v", got)
	}
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	b.SetClock(func() time.Time { return now })
	l, _ := b.TryAcquire()
	l.Release()
	if got := ph.status(b); got.DVitestHoldUntil != "2026-12-14T10:00:20Z" || got.Waiters < 1 {
		t.Fatalf("hold end in healthz: %+v", got)
	}
}

// The implicit host total (no concurrent) never wraps to a non-positive
// value, which the broker would read as unlimited.
func TestEffectiveConcurrentSaturates(t *testing.T) {
	huge := []*scaleSetRuntime{{maxRunners: math.MaxInt}, {maxRunners: math.MaxInt}}
	if got := effectiveConcurrent(config.Config{}, huge); got <= 0 || got > math.MaxInt32 {
		t.Fatalf("host total %d: wrapped or above MaxInt32", got)
	}
	if got := effectiveConcurrent(config.Config{}, []*scaleSetRuntime{{maxRunners: 3}, {maxRunners: 4}}); got != 7 {
		t.Fatalf("control: 3 + 4 = %d", got)
	}
}

// The broker exists before the Tart guests are known (the pool serves
// first), so a set's "can use a slot now" is read late: a set found to run
// a Linux guest never waits for a macOS permit.
func TestCanUseFollowsTheDetectedGuest(t *testing.T) {
	for _, guest := range []provider.TartGuest{provider.TartGuestLinux, provider.TartGuestMacOS} {
		// No permit: no macOS VM can start now.
		vm := &scaleSetRuntime{index: 0, config: config.ScaleSetConfig{ScaleSetName: "vm", Priority: "high"}, tart: &tartRuntime{host: provider.NewTartHostCoordinator(1), permitFree: func() bool { return false }}}
		b := capacity.NewBroker(1)
		registerCapacity(b, []*scaleSetRuntime{vm})
		detect := func(context.Context, string, string) (provider.TartGuest, error) { return guest, nil }
		if err := detectTartGuests(context.Background(), []*scaleSetRuntime{vm}, detect, slog.New(slog.DiscardHandler)); err != nil {
			t.Fatal(err)
		}
		vm.capacity.SetDemand(1)
		lease, busy := b.TryAcquire()
		if guest == provider.TartGuestLinux && busy != capacity.BusyCIWaiting {
			t.Fatalf("a Linux-guest set with demand must keep the slot from dvitest: lease %v busy %v", lease, busy)
		}
		if guest == provider.TartGuestMacOS && lease == nil {
			t.Fatalf("control: a macOS set that cannot start must not keep the slot: busy %v", busy)
		}
		if lease != nil {
			lease.Release()
		}
	}
}

// A macOS set with a free permit is CI demand that keeps a slot from
// dvitest; one with no permit is not.
func TestAFreePermitMakesAMacSetDemand(t *testing.T) {
	for _, canStart := range []bool{true, false} {
		mac := &scaleSetRuntime{index: 0, config: config.ScaleSetConfig{ScaleSetName: "mac", Priority: "high"}, tart: &tartRuntime{host: provider.NewTartHostCoordinator(1), guest: provider.TartGuestMacOS, guestKnown: true, permitFree: func() bool { return canStart }}}
		b := capacity.NewBroker(1)
		registerCapacity(b, []*scaleSetRuntime{mac})
		mac.capacity.SetDemand(1)
		lease, busy := b.TryAcquire()
		if canStart && busy != capacity.BusyCIWaiting {
			t.Fatalf("a Mac set that can start must keep the slot: busy %q", busy)
		}
		if !canStart && lease == nil {
			t.Fatalf("control: a Mac set that cannot start must not keep the slot: busy %q", busy)
		}
		if lease != nil {
			lease.Release()
		}
	}
}

// Pins the set's poll value as main wires it (Codex r8 P2): a runner
// recorded and a slot freed while the set's runners are read leave the
// value one short (2, not 3), so its read must be older than the release.
// Control: the same, before the read -> 3 with the current release count.
func TestPollAdvertisedReadsTheReleaseCountBeforeItsRunners(t *testing.T) {
	for _, interleave := range []bool{true, false} {
		t.Run(fmt.Sprintf("interleave=%v", interleave), func(t *testing.T) {
			b := capacity.NewBroker(4)
			ci := b.Register("ci", 0)
			for range 2 {
				if _, err := ci.Acquire(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			dv := b.Reserve()
			b.Reserve()
			_, before := ci.AdvertisedFrom(zeroOwn, 4)
			runners := 1
			record := func() { runners = 2; dv.Release() }
			if !interleave {
				record()
			}
			own := func() int {
				n := runners
				if interleave && runners == 1 {
					record()
				}
				return n
			}
			n, read := pollAdvertised(ci, own, 4)()
			_, now := ci.AdvertisedFrom(zeroOwn, 4)
			if now != before+1 {
				t.Fatalf("release count %d -> %d, want one release", before, now)
			}
			if !interleave {
				if n != 3 || read != now {
					t.Fatalf("control: (%d, read %d), want (3, read %d)", n, read, now)
				}
				return
			}
			if n < 3 && read == now {
				t.Fatalf("the value %d missed the freed slot (want 3) yet carries the release count after it (%d)", n, read)
			}
		})
	}
}

// zeroOwn is a set with no runners of its own, for AdvertisedFrom.
func zeroOwn() int { return 0 }
