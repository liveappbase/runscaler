package provider

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	dockerclient "github.com/moby/moby/client"

	"github.com/ysya/runscaler/internal/shell"
)

// A daemon with no-new-privileges (rootless D1 sets it for every container) refuses the runner's sudo, so the
// runner cannot take ownership of the shared and cache volumes itself. The root initializer must do it, at the
// runner's own mount paths (so a fresh volume is seeded from the runner image exactly as the runner would seed it).
func TestDinDInitOwnsPersistentVolumesWithoutSudo(t *testing.T) {
	m := newDinDFake()
	m.noNewPrivs = true
	init := captureDinDInit(m)
	p := newDinDTestProvider(m)
	if _, err := p.StartInstance(context.Background(), "owner", ""); err != nil {
		t.Fatal(err)
	}
	runner := dinDObject(t, m, "runner")
	cmd := strings.Join(init.Config.Cmd, " ")
	if init.Config.User != "0" || strings.Contains(cmd, "sudo") {
		t.Fatalf("init must run as uid 0 without sudo: user %q cmd %q", init.Config.User, cmd)
	}
	persistent := p.persistentMounts()
	if len(persistent) < 2 {
		t.Fatalf("control: the test provider must have a shared and a cache volume, got %d", len(persistent))
	}
	for _, want := range persistent {
		found := false
		for _, got := range init.HostConfig.Mounts {
			if got.Source == want.Source && got.Target == want.Target {
				found = true
				if got.VolumeOptions != nil && got.VolumeOptions.NoCopy {
					t.Fatalf("init mounts %s with NoCopy: a fresh volume would not be seeded from the runner image", want.Target)
				}
			}
		}
		if !found {
			t.Fatalf("init does not mount %s at %s: %+v", want.Source, want.Target, init.HostConfig.Mounts)
		}
		if !strings.Contains(cmd, "own_volume "+shell.Quote(want.Target)) {
			t.Fatalf("init does not take ownership of %s: %q", want.Target, cmd)
		}
		inRunner := false
		for _, got := range runner.HostConfig.Mounts {
			inRunner = inRunner || (got.Source == want.Source && got.Target == want.Target)
		}
		if !inRunner {
			t.Fatalf("control: the runner must mount %s at %s", want.Source, want.Target)
		}
	}
	if !strings.Contains(cmd, `[ "$(stat -c %u "$1")" = 1001 ] || { echo "taking ownership of $1"; chown -R 1001:123 "$1"; }`) {
		t.Fatalf("init's ownership step must skip an owned volume and chown the rest to 1001:123: %q", cmd)
	}
}

// With no persistent volume the initializer keeps its old command and mounts: nothing more to own.
func TestDinDInitWithoutPersistentVolumesUnchanged(t *testing.T) {
	m := newDinDFake()
	init := captureDinDInit(m)
	p := newDinDTestProvider(m)
	p.sharedVolume, p.cacheVolumes = "", nil
	if _, err := p.StartInstance(context.Background(), "plain", ""); err != nil {
		t.Fatal(err)
	}
	if old := "chown 1001:123 /dind-work /dind-externals && cp -a /home/runner/externals/. /dind-externals/"; len(init.HostConfig.Mounts) != 2 || strings.Join(init.Config.Cmd, " ") != old {
		t.Fatalf("init changed with no persistent volume: mounts %+v cmd %q", init.HostConfig.Mounts, init.Config.Cmd)
	}
}

// When the daemon exits before it is ready, the error must carry the daemon's exit code and its last log lines:
// that is the only place the reason is visible (the rollback removes the container).
func TestDinDDaemonExitErrorCarriesItsLog(t *testing.T) {
	m := newDinDFake()
	m.daemonExits = true
	m.logs = map[string]string{"daemon": "level=info msg=\"starting\"\nfailed to mount overlay: operation not permitted\n"}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(context.Background(), "dies", "")
	if err == nil {
		t.Fatal("startup succeeded with a dead daemon")
	}
	for _, want := range []string{"DinD daemon exited before becoming ready", "exit code 1", "failed to mount overlay: operation not permitted"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("rollback leaked resources: %d containers, %d volumes", len(m.objects), len(m.stores))
	}
}

// A log read that fails must not hide the exit itself.
func TestDinDDaemonExitErrorWithoutLog(t *testing.T) {
	m := newDinDFake()
	m.daemonExits = true
	m.logsFail = true
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(context.Background(), "dies", "")
	if err == nil || !strings.Contains(err.Error(), "DinD daemon exited before becoming ready") || !strings.Contains(err.Error(), "log unavailable") {
		t.Fatalf("error %v", err)
	}
}

// captureDinDInit records the initializer's create options (the provider removes the container after it ran).
func captureDinDInit(m *dinDFake) *dockerclient.ContainerCreateOptions {
	got := &dockerclient.ContainerCreateOptions{}
	m.onCreate = func(o dockerclient.ContainerCreateOptions) {
		if o.Config.Labels[dindRoleLabel] == "init" {
			*got = o
		}
	}
	return got
}

func dinDFakeLogStream(text string) io.ReadCloser {
	var b bytes.Buffer
	for _, line := range strings.SplitAfter(text, "\n") {
		for line != "" { // Docker splits a log entry longer than 16 KiB into 16 KiB frames
			part := line[:min(len(line), 16*1024)]
			line = line[len(part):]
			header := make([]byte, 8)
			header[0] = byte(stdcopy.Stderr)
			binary.BigEndian.PutUint32(header[4:], uint32(len(part)))
			b.Write(header)
			b.WriteString(part)
		}
	}
	return io.NopCloser(&b)
}

// A daemon that runs but never becomes ready until the startup deadline must also leave its last log lines in the
// error (the rollback removes it); the log is read after the deadline, so it needs its own short context.
func TestDinDReadinessTimeoutCarriesItsLog(t *testing.T) {
	m := newDinDFake()
	m.starting = true
	m.logs = map[string]string{"daemon": "level=info msg=\"waiting for containerd\"\nfailed to start containerd: timeout\n"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.onCreate = func(o dockerclient.ContainerCreateOptions) {
		if o.Config.Labels[dindRoleLabel] == "daemon" {
			time.AfterFunc(300*time.Millisecond, cancel)
		}
	}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(ctx, "slow", "")
	if err == nil {
		t.Fatal("startup succeeded with a daemon that never became ready")
	}
	for _, want := range []string{"wait for DinD daemon readiness", "failed to start containerd: timeout"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("rollback leaked resources: %d containers, %d volumes", len(m.objects), len(m.stores))
	}
}

// An initializer that fails must leave its log in the error: the rollback removes it.
func TestDinDInitFailureCarriesItsLog(t *testing.T) {
	m := newDinDFake()
	m.initExit = 1
	m.logs = map[string]string{"init": "cp: cannot stat '/home/runner/externals/.': No such file or directory\n"}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(context.Background(), "initfail", "")
	if err == nil {
		t.Fatal("startup succeeded with a failed initializer")
	}
	for _, want := range []string{"DinD initializer exited with code 1", "cannot stat '/home/runner/externals/.'"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("rollback leaked resources: %d containers, %d volumes", len(m.objects), len(m.stores))
	}
}

// Long log lines: the reason is in the NEWEST lines, so the tail keeps the end, marks the cut, and stays bounded.
func TestDinDDaemonLogTailKeepsTheNewestLines(t *testing.T) {
	m := newDinDFake()
	m.daemonExits = true
	var b strings.Builder
	for i := range 40 {
		fmt.Fprintf(&b, "line%02d %s\n", i, strings.Repeat("x", 1024))
	}
	b.WriteString("REASON-LAST: failed to create shim\n")
	m.logs = map[string]string{"daemon": b.String()}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(context.Background(), "longlog", "")
	if err == nil {
		t.Fatal("startup succeeded with a dead daemon")
	}
	e := err.Error()
	if !strings.Contains(e, "REASON-LAST: failed to create shim") || !strings.Contains(e, "[earlier log cut]") || len(e) > 17*1024 {
		t.Fatalf("tail lost the newest line, lacks the cut marker, or is unbounded (%d bytes): ...%s", len(e), e[max(0, len(e)-300):])
	}
	if strings.Contains(e, "line00 ") {
		t.Fatalf("control: 41 KiB of log must not fit in the bound")
	}
}

// The deadline can fire during the readiness inspect itself: that path must also carry the log.
func TestDinDReadinessCancelDuringInspectCarriesItsLog(t *testing.T) {
	m := newDinDFake()
	m.starting = true
	m.logs = map[string]string{"daemon": "failed to start containerd: timeout\n"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.onInspect = func(role string) {
		if role == "daemon" {
			cancel()
		}
	}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(ctx, "cancel", "")
	if err == nil || !strings.Contains(err.Error(), "failed to start containerd: timeout") {
		t.Fatalf("error %v lacks the daemon log", err)
	}
}

// An unhealthy daemon also leaves its log in the error.
func TestDinDUnhealthyDaemonCarriesItsLog(t *testing.T) {
	m := newDinDFake()
	m.unhealthy = true
	m.logs = map[string]string{"daemon": "Error starting daemon: iptables failed\n"}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(context.Background(), "sick", "")
	if err == nil || !strings.Contains(err.Error(), "became unhealthy") || !strings.Contains(err.Error(), "iptables failed") {
		t.Fatalf("error %v", err)
	}
}

// The initializer's shell text, run for real with fake stat/chown/cp: taking ownership of a persistent volume is
// best effort (as the runner's own fix_own was): a failed chown -R does not fail the start and does not skip the next
// volume; a failure of the initializer's own steps does fail it (control); an owned volume is skipped.
func TestDinDInitCommandOwnership(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	write := func(name, body string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!"+sh+"\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write("stat", `echo "$FAKE_UID"`)
	write("cp", `exit 0`)
	write("chown", `echo "chown $*" >> "`+calls+`"; case "$1" in -R) exit "$FAKE_RFAIL" ;; *) exit "$FAKE_FAIL" ;; esac`)
	cmd := dinDInitCommand([]string{"/shared", "/home/runner/.cache"})
	run := func(uid, rfail, fail string) (int, string) {
		_ = os.Remove(calls)
		c := exec.Command(sh, "-c", cmd)
		c.Env = []string{"PATH=" + dir, "FAKE_UID=" + uid, "FAKE_RFAIL=" + rfail, "FAKE_FAIL=" + fail}
		err := c.Run()
		got, _ := os.ReadFile(calls)
		if err == nil {
			return 0, string(got)
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode(), string(got)
		}
		t.Fatal(err)
		return -1, ""
	}
	if rc, got := run("0", "0", "0"); rc != 0 || !strings.Contains(got, "chown -R 1001:123 /shared") || !strings.Contains(got, "chown -R 1001:123 /home/runner/.cache") {
		t.Fatalf("root-owned volumes: rc %d calls %q", rc, got)
	}
	if rc, got := run("0", "1", "0"); rc != 0 || !strings.Contains(got, "chown -R 1001:123 /home/runner/.cache") {
		t.Fatalf("a failed chown -R must not fail the start, and must not skip the next volume: rc %d calls %q", rc, got)
	}
	if rc, got := run("1001", "1", "0"); rc != 0 || strings.Contains(got, "chown -R") {
		t.Fatalf("owned volumes must be skipped: rc %d calls %q", rc, got)
	}
	if rc, _ := run("0", "0", "1"); rc == 0 {
		t.Fatal("control: a failed chown of the initializer's own folders must fail the start")
	}
}

// The deadline error keeps its cause: a caller can still tell a deadline from other failures.
func TestDinDReadinessErrorWrapsTheContextError(t *testing.T) {
	m := newDinDFake()
	m.starting = true
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.onInspect = func(role string) {
		if role == "daemon" {
			cancel()
		}
	}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(ctx, "wrap", "")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v does not wrap context.Canceled", err)
	}
}

// An initializer still running at the startup deadline (for example a long chown) must also leave its log.
func TestDinDInitDeadlineCarriesItsLog(t *testing.T) {
	m := newDinDFake()
	m.initBlocks = true
	m.logs = map[string]string{"init": "taking ownership of /shared\n"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.onCreate = func(o dockerclient.ContainerCreateOptions) {
		if o.Config.Labels[dindRoleLabel] == "init" {
			time.AfterFunc(300*time.Millisecond, cancel)
		}
	}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(ctx, "slowinit", "")
	if err == nil || !strings.Contains(err.Error(), "taking ownership of /shared") || !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v lacks the init log or the cause", err)
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("rollback leaked resources: %d containers, %d volumes", len(m.objects), len(m.stores))
	}
}

// The initializer names a volume before it walks it (a long chown then shows in the init log), and says nothing for
// a volume it skips.
func TestDinDInitCommandNamesTheVolumeItOwns(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	dir := t.TempDir()
	for name, body := range map[string]string{"stat": `echo "$FAKE_UID"`, "cp": "exit 0", "chown": "exit 0"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!"+sh+"\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := dinDInitCommand([]string{"/shared"})
	for uid, want := range map[string]bool{"0": true, "1001": false} {
		c := exec.Command(sh, "-c", cmd)
		c.Env = []string{"PATH=" + dir, "FAKE_UID=" + uid}
		out, err := c.CombinedOutput()
		if err != nil || strings.Contains(string(out), "taking ownership of /shared") != want {
			t.Fatalf("uid %s: err %v output %q, want the line: %v", uid, err, out, want)
		}
	}
}

// A last log line longer than the tail bound (Docker sends it as a 16 KiB and a 4 KiB frame) keeps its end.
func TestDinDDaemonLogTailKeepsALongLastLine(t *testing.T) {
	m := newDinDFake()
	m.daemonExits = true
	m.logs = map[string]string{"daemon": "early line\n" + strings.Repeat("y", 20*1024-4) + "END\n"}
	p := newDinDTestProvider(m)
	_, err := p.StartInstance(context.Background(), "longline", "")
	if err == nil {
		t.Fatal("startup succeeded with a dead daemon")
	}
	e := err.Error()
	if !strings.Contains(e, "yEND") || !strings.Contains(e, "[earlier log cut]") || len(e) > 17*1024 {
		t.Fatalf("the long last line lost its end, or no marker, or unbounded (%d bytes): ...%s", len(e), e[max(0, len(e)-200):])
	}
}
