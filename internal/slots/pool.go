package slots

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/ysya/runscaler/internal/capacity"
)

// The busy words a claim can get, in the protocol's order.
const (
	BusyFull      = "full"
	BusyCIWaiting = "ci-waiting"
	BusyOff       = "off"
	BusyNoScope   = "no-scope"
	BusyNoLimits  = "no-limits"
	BusyHeld      = "held"
	BusyDraining  = "draining"
	BusyStarting  = "starting"
	BusyUnknown   = "unknown"
)

// Peer is who sent a claim, from the socket's credentials.
type Peer struct{ PID, UID int }

// Checker is the root `dvt-reaper --check`: the ControlGroup of dvtest's unit
// dvt-<run-id>.scope, or ErrNoUnit.
type Checker interface {
	Check(ctx context.Context, runID string) (string, error)
}

// Options configure a Pool.
type Options struct {
	Broker        *capacity.Broker
	FS            FS
	Checker       Checker
	GrantedDir    string
	Off           bool
	OffFile       string
	LeaseMax      time.Duration
	SlotCPUs      int
	SlotMemoryMiB int64
	CheckTimeout  time.Duration
	SweepEvery    time.Duration
	LimitsEvery   time.Duration
	Logger        *slog.Logger
	Now           func() time.Time
}

// Health is the pool's part of healthz.
type Health struct {
	DVitestInUse            int  `json:"dvitest_in_use"`
	Waiters                 int  `json:"waiters"`
	DVitestOverTime         int  `json:"dvitest_over_time"`
	DVitestOverLimit        int  `json:"dvitest_over_limit"`
	DVitestUnclaimed        int  `json:"dvitest_unclaimed"`
	DVitestMarkerUnreadable int  `json:"dvitest_marker_unreadable"`
	Off                     bool `json:"dvitest_off"`
	MarkerDirMissing        bool `json:"dvitest_marker_dir_missing"`
}

type grant struct {
	path      string
	inode     uint64
	lease     *capacity.Lease
	since     time.Time
	overLimit bool
	overTime  bool
	// unreadable: Recover could not read the marker, so the slot is held
	// (fail closed) until the marker reads again or is gone.
	unreadable bool
}

// Pool grants dvitest slots from the broker.
type Pool struct {
	o         Options
	mu        sync.Mutex
	grants    map[string]*grant
	draining  bool
	unclaimed int
	wake      chan struct{}
}

var runIDPattern = regexp.MustCompile(`^[a-z0-9-]{1,64}$`)

// New builds a Pool; call Recover before serving.
func New(o Options) *Pool {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Pool{o: o, grants: map[string]*grant{}, wake: make(chan struct{}, 1)}
}

func (p *Pool) checkTimeout() time.Duration { return orDefault(p.o.CheckTimeout, 5*time.Second) }
func (p *Pool) sweepEvery() time.Duration   { return orDefault(p.o.SweepEvery, 5*time.Second) }
func (p *Pool) limitsEvery() time.Duration  { return orDefault(p.o.LimitsEvery, time.Minute) }

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// Recover counts the slots the grant markers name, before anyone is served:
// a marker whose cgroup has the marker's inode and is populated or
// unreadable reserves one slot; any other marker goes. A populated
// dvt-*.scope with no marker is counted only as unclaimed.
func (p *Pool) Recover() error {
	entries, err := os.ReadDir(p.o.GrantedDir)
	if errors.Is(err, fs.ErrNotExist) {
		// No directory, no markers: starting is safe. Claims answer busy
		// unknown (no marker can be written) until it exists.
		p.o.Logger.Error("The grant marker directory is missing; dvitest claims answer busy unknown", slog.String("dir", p.o.GrantedDir))
		return nil
	}
	if err != nil {
		return fmt.Errorf("read grant markers: %w", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	marked := map[string]bool{}
	for _, e := range entries {
		runID := e.Name()
		path, inode, err := p.readMarker(runID)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			continue
		case err != nil && !errors.Is(err, errMalformedMarker):
			p.grants[runID] = &grant{unreadable: true, lease: p.o.Broker.Reserve(), since: p.o.Now()}
			p.o.Logger.Warn("A grant marker cannot be read; its slot stays reserved", slog.String("run", runID), slog.Any("error", err))
			continue
		case err == nil && runIDPattern.MatchString(runID) && p.live(path, inode):
			p.grants[runID] = &grant{path: path, inode: inode, lease: p.o.Broker.Reserve(), since: p.o.Now()}
			marked[path] = true
			p.o.Logger.Info("dvitest slot reserved from its grant marker", slog.String("run", runID), slog.String("cgroup", path))
			continue
		}
		p.removeMarker(runID)
	}
	p.unclaimed = p.countUnclaimed(marked)
	return nil
}

// readMarker reads one marker. A symlink, a non-regular file or a record
// ParseMarker refuses is errMalformedMarker; ENOENT is fs.ErrNotExist; any
// other error means the marker could not be read.
func (p *Pool) readMarker(runID string) (string, uint64, error) {
	f, err := os.OpenFile(filepath.Join(p.o.GrantedDir, runID), os.O_RDONLY|syscallNoFollow|syscallNonBlock, 0)
	if errors.Is(err, syscall.ELOOP) {
		return "", 0, errMalformedMarker
	}
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", 0, err
	}
	if !info.Mode().IsRegular() {
		return "", 0, errMalformedMarker
	}
	b, err := io.ReadAll(io.LimitReader(f, MarkerMaxBytes+1))
	if err != nil {
		return "", 0, err
	}
	return ParseMarker(b)
}

// live: the cgroup at path still has inode and is populated (or unreadable).
func (p *Pool) live(path string, inode uint64) bool {
	got, err := p.o.FS.inode(path)
	if err != nil {
		return !errors.Is(err, fs.ErrNotExist)
	}
	return got == inode && p.o.FS.state(path) == scopePopulated
}

func (p *Pool) removeMarker(runID string) {
	if err := os.Remove(filepath.Join(p.o.GrantedDir, runID)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		p.o.Logger.Warn("Failed to remove a grant marker", slog.String("run", runID), slog.Any("error", err))
	}
}

var unitScopePattern = regexp.MustCompile(`^dvt-[a-z0-9-]{1,64}\.scope$`)

func (p *Pool) countUnclaimed(marked map[string]bool) int {
	n := 0
	root := filepath.Join(p.o.FS.CgroupRoot, "user.slice")
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() || !unitScopePattern.MatchString(d.Name()) {
			return nil
		}
		rel := "/" + filepathRel(p.o.FS.CgroupRoot, path)
		if !marked[rel] && p.o.FS.state(rel) == scopePopulated {
			n++
			p.o.Logger.Warn("A populated dvitest scope has no grant marker; it is not counted", slog.String("cgroup", rel))
		}
		return filepath.SkipDir
	})
	return n
}

func filepathRel(base, target string) string {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return target
	}
	return filepath.ToSlash(rel)
}

func busy(word string) string { return "busy " + word }

func (p *Pool) off() bool {
	if p.o.Off {
		return true
	}
	if p.o.OffFile == "" {
		return false
	}
	_, err := os.Stat(p.o.OffFile)
	return !errors.Is(err, fs.ErrNotExist)
}

// Claim answers `claim <run-id>` from peer.
func (p *Pool) Claim(ctx context.Context, runID string, peer Peer) string {
	if p.off() {
		return busy(BusyOff)
	}
	p.mu.Lock()
	draining := p.draining
	p.mu.Unlock()
	switch {
	case draining:
		return busy(BusyDraining)
	case !p.o.Broker.AllDemandRead():
		return busy(BusyStarting)
	case !runIDPattern.MatchString(runID):
		return busy(BusyNoScope)
	}
	path, err := p.o.FS.peerCgroup(peer.PID)
	if err != nil || !scopeOf(path, runID, peer.UID) {
		return busy(BusyNoScope)
	}
	// The inode is read before every check and again after the marker, so
	// the checks, the marker and the slot all bind to one incarnation.
	inode, err := p.o.FS.inode(path)
	if err != nil {
		return busy(BusyNoScope)
	}
	// A scope older than this is no new run's: the root reaper kills a scope
	// with no grant marker 5 minutes after it first sees it, so a late
	// grant could be killed just after its marker. The holder claims within
	// seconds of its scope's start. Unreadable is refused too.
	if changed, err := p.o.FS.changed(path); err != nil || p.o.Now().Sub(changed) > scopeMaxAge {
		return busy(BusyNoScope)
	}
	checkCtx, cancel := context.WithTimeout(ctx, p.checkTimeout())
	unit, err := p.o.Checker.Check(checkCtx, runID)
	cancel()
	switch {
	case errors.Is(err, ErrNoUnit):
		return busy(BusyNoScope)
	case err != nil:
		p.o.Logger.Warn("dvitest claim: the scope check gave no answer", slog.String("run", runID), slog.Any("error", err))
		return busy(BusyUnknown)
	case unit != path:
		return busy(BusyNoScope)
	}
	if !p.withinSlot(path) {
		return busy(BusyNoLimits)
	}
	return p.grant(runID, peer, path, inode)
}

// scopeMaxAge is the oldest scope a claim is granted for.
const scopeMaxAge = 120 * time.Second

func (p *Pool) grant(runID string, peer Peer, path string, inode uint64) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.draining {
		return busy(BusyDraining)
	}
	if _, held := p.grants[runID]; held {
		return busy(BusyHeld)
	}
	if p.markerDirMissing() {
		return busy(BusyUnknown)
	}
	lease, why := p.o.Broker.TryAcquire()
	if lease == nil {
		return busy(string(why))
	}
	if err := WriteMarker(p.o.GrantedDir, runID, path, inode); err != nil {
		lease.Release()
		p.o.Logger.Warn("dvitest claim: grant marker not written; no slot", slog.String("run", runID), slog.Any("error", err))
		return busy(BusyUnknown)
	}
	// The commit: with the lease held (state counts it) and the marker
	// written, everything the grant binds to is read again from the live
	// scope, the off switch last. Any change leaves no marker and no lease.
	if why := p.final(runID, peer, path, inode); why != "" {
		p.removeMarker(runID)
		lease.Release()
		p.o.Logger.Warn("dvitest claim: the scope changed during the claim; no slot", slog.String("run", runID), slog.String("busy", why))
		return busy(why)
	}
	p.grants[runID] = &grant{path: path, inode: inode, lease: lease, since: p.o.Now()}
	p.o.Logger.Info("dvitest slot granted", slog.String("run", runID), slog.String("cgroup", path))
	p.poke()
	return "granted"
}

// final is "" when the claim may commit, else its busy reason.
func (p *Pool) final(runID string, peer Peer, path string, inode uint64) string {
	if now, err := p.o.FS.inode(path); err != nil || now != inode {
		return BusyUnknown
	}
	if now, err := p.o.FS.peerCgroup(peer.PID); err != nil || now != path || !p.o.FS.populated(path) {
		return BusyNoScope
	}
	if !p.withinSlot(path) {
		return BusyNoLimits
	}
	if p.off() {
		return BusyOff
	}
	return ""
}

// scopeOf: path is user@<uid>.service/.../dvt-<run-id>.scope of the peer's uid.
func scopeOf(path, runID string, uid int) bool {
	u := strconv.Itoa(uid)
	prefix := "/user.slice/user-" + u + ".slice/user@" + u + ".service/"
	rest, ok := cutPrefix(path, prefix)
	if !ok {
		return false
	}
	leaf := "dvt-" + runID + ".scope"
	return rest == leaf || hasSuffixDir(rest, leaf)
}

func cutPrefix(s, prefix string) (string, bool) {
	if len(s) < len(prefix) || s[:len(prefix)] != prefix {
		return "", false
	}
	return s[len(prefix):], true
}

func hasSuffixDir(s, leaf string) bool {
	return len(s) > len(leaf) && s[len(s)-len(leaf)-1:] == "/"+leaf
}

func (p *Pool) withinSlot(path string) bool {
	cpus, memory, err := p.o.FS.limits(path)
	if err != nil {
		return false
	}
	return cpus <= float64(p.o.SlotCPUs) && memory <= p.o.SlotMemoryMiB*1024*1024
}

// State answers `state`: in_use waiters dvitest_in_use limit, or off.
func (p *Pool) State() string {
	if p.off() {
		return "off"
	}
	s := p.o.Broker.Snapshot()
	return fmt.Sprintf("%d %d %d %d", s.InUse, s.Waiters, s.DVitestInUse, s.Limit)
}

// Sweep frees every granted slot whose scope is empty, gone or replaced.
// Never on a timer: an old lease is flagged, not freed.
func (p *Pool) Sweep() {
	p.mu.Lock()
	var freed []*capacity.Lease
	for runID, g := range p.grants {
		if g.unreadable && !p.rereadMarker(runID, g) {
			continue
		}
		if g.unreadable {
			delete(p.grants, runID)
			freed = append(freed, g.lease)
			p.o.Logger.Info("dvitest slot freed: its unreadable marker is gone", slog.String("run", runID))
			continue
		}
		inode, err := p.o.FS.inode(g.path)
		gone := err != nil && errors.Is(err, fs.ErrNotExist)
		replaced := err == nil && inode != g.inode
		if !gone && !replaced && p.o.FS.state(g.path) != scopeEmpty {
			continue
		}
		delete(p.grants, runID)
		p.removeMarker(runID)
		freed = append(freed, g.lease)
		p.o.Logger.Info("dvitest slot freed", slog.String("run", runID), slog.Bool("gone", gone), slog.Bool("replaced", replaced))
	}
	p.mu.Unlock()
	for _, l := range freed {
		l.Release()
	}
}

// rereadMarker retries a marker Recover could not read. It reports whether
// the grant is settled: still unreadable -> false (keep the slot); gone ->
// true with g.unreadable left set (free it); malformed -> removed, likewise;
// read -> g takes its path and inode and the normal checks apply.
func (p *Pool) rereadMarker(runID string, g *grant) bool {
	path, inode, err := p.readMarker(runID)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return true
	case errors.Is(err, errMalformedMarker):
		p.removeMarker(runID)
		return true
	case err != nil:
		return false
	}
	g.path, g.inode, g.unreadable = path, inode, false
	return true
}

// CheckLimits re-reads every granted scope's limits and age (flags only).
func (p *Pool) CheckLimits() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.o.Now()
	for runID, g := range p.grants {
		g.overTime = p.o.LeaseMax > 0 && now.Sub(g.since) > p.o.LeaseMax
		if g.unreadable {
			continue
		}
		over := !p.withinSlot(g.path)
		if over && !g.overLimit {
			p.o.Logger.Warn("dvitest scope above the slot or unreadable", slog.String("run", runID))
		}
		g.overLimit = over
	}
}

// SetDraining makes every later claim busy draining. Granted slots and their
// markers stay.
func (p *Pool) SetDraining() {
	p.mu.Lock()
	p.draining = true
	p.mu.Unlock()
}

// Health reads the pool for healthz.
func (p *Pool) Health() Health {
	s := p.o.Broker.Snapshot()
	h := Health{DVitestInUse: s.DVitestInUse, Waiters: s.Waiters, Off: p.off(), MarkerDirMissing: p.markerDirMissing()}
	p.mu.Lock()
	defer p.mu.Unlock()
	h.DVitestUnclaimed = p.unclaimed
	for _, g := range p.grants {
		if g.overLimit {
			h.DVitestOverLimit++
		}
		if g.overTime {
			h.DVitestOverTime++
		}
		if g.unreadable {
			h.DVitestMarkerUnreadable++
		}
	}
	return h
}

func (p *Pool) markerDirMissing() bool {
	_, err := os.Stat(p.o.GrantedDir)
	return errors.Is(err, fs.ErrNotExist)
}

func (p *Pool) poke() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *Pool) paths() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, 0, len(p.grants))
	for _, g := range p.grants {
		if g.unreadable {
			continue
		}
		out = append(out, filepath.Join(p.o.FS.CgroupRoot, g.path, "cgroup.events"))
	}
	return out
}

// Run sweeps every 5 s and on each cgroup.events change, and re-reads limits
// every 60 s, until ctx ends.
func (p *Pool) Run(ctx context.Context) {
	events := newEventWatcher(p.o.Logger)
	defer events.Close()
	sweep := time.NewTicker(p.sweepEvery())
	defer sweep.Stop()
	limits := time.NewTicker(p.limitsEvery())
	defer limits.Stop()
	events.Watch(p.paths())
	for {
		select {
		case <-ctx.Done():
			return
		case <-sweep.C:
		case <-events.C():
		case <-p.wake: // a grant: sweep at once, its scope may already be empty
		case <-limits.C:
			p.CheckLimits()
		}
		p.Sweep()
		events.Watch(p.paths())
	}
}
