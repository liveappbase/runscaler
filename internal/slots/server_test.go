package slots

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// shortDir keeps socket paths under the 104-byte sun_path limit on macOS.
func shortDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("/tmp", "rsslot")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		entries, _ := os.ReadDir(d)
		for _, e := range entries {
			_ = os.Remove(filepath.Join(d, e.Name()))
		}
		_ = os.Remove(d)
	})
	return d
}

type served struct {
	*fixture
	sock string
	srv  *Server
}

func serve(t *testing.T, f *fixture, mutate ...func(*Server)) *served {
	t.Helper()
	sock := filepath.Join(shortDir(t), "broker.sock")
	ln, err := Listen(sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &Server{Pool: f.pool}
	for _, m := range mutate {
		m(srv)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx, ln); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return &served{fixture: f, sock: sock, srv: srv}
}

func (s *served) ask(t *testing.T, line string) (string, error) {
	t.Helper()
	c, err := net.Dial("unix", s.sock)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(c, line); err != nil {
		return "", err
	}
	b, err := io.ReadAll(c)
	return string(b), err
}

// realRun is a run whose scope holds this test process, so the socket's own
// peer credentials lead to it.
func (f *fixture) realRun(runID string) {
	u := os.Getuid()
	rel := fmt.Sprintf("/user.slice/user-%d.slice/user@%d.service/app.slice/dvt-%s.scope", u, u, runID)
	f.populate(rel, true)
	f.write(rel, "cpu.max", slotCPU)
	f.write(rel, "memory.max", slotMem)
	f.check.answer[runID] = rel
	f.peer(os.Getpid(), rel)
}

func TestSocketClaimAndState(t *testing.T) {
	s := serve(t, newFixture(t, 4).ready())
	s.realRun("r1")
	if got, _ := s.ask(t, "claim r1\n"); got != "granted\n" {
		t.Fatalf("claim through the socket: %q", got)
	}
	if got, _ := s.ask(t, "claim r1\n"); got != "busy held\n" {
		t.Fatalf("second claim: %q", got)
	}
	if got, _ := s.ask(t, "state\n"); got != "1 0 1 4\n" {
		t.Fatalf("state: %q", got)
	}
	if got, _ := s.ask(t, "claim r2\n"); got != "busy no-scope\n" {
		t.Fatalf("this process is not in r2's scope: %q", got)
	}
}

// The socket is mode 0660 whatever groups the test process has.
func TestSocketMode(t *testing.T) {
	sock := filepath.Join(shortDir(t), "broker.sock")
	ln, err := Listen(sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	info, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o660 {
		t.Fatalf("socket mode %o, want 660", perm)
	}
}

// The socket takes its directory's group (setgid directory).
func TestSocketGroup(t *testing.T) {
	groups, _ := os.Getgroups()
	other := -1
	for _, g := range groups {
		if g != os.Getgid() {
			other = g
			break
		}
	}
	if other < 0 {
		t.Skip("the socket-group check needs the test process in a second group (the mode check, TestSocketMode, runs anyway)")
	}
	dir := shortDir(t)
	if err := os.Chown(dir, -1, other); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o2750|os.ModeSetgid); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "broker.sock")
	ln, err := Listen(sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	info, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	if gid := int(info.Sys().(*syscall.Stat_t).Gid); gid != other {
		t.Fatalf("socket group %d, want the directory's %d", gid, other)
	}
}

func TestSocketCaps(t *testing.T) {
	s := serve(t, newFixture(t, 4).ready(), func(srv *Server) { srv.FirstRequest = 300 * time.Millisecond })
	var held []net.Conn
	for range 16 {
		c, err := net.Dial("unix", s.sock)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	time.Sleep(50 * time.Millisecond)
	if got, _ := s.ask(t, "state\n"); got != "" {
		t.Fatalf("17th connection answered: %q", got)
	}
	held[0].Close()
	time.Sleep(50 * time.Millisecond)
	if got, _ := s.ask(t, "state\n"); got == "" {
		t.Fatal("control: a freed connection slot must answer")
	}
	start := time.Now()
	_ = held[1].SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := bufio.NewReader(held[1]).ReadString('\n'); err != io.EOF {
		t.Fatalf("a silent connection must be closed, got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("silent connection kept past the first-request limit")
	}
	for _, c := range held {
		c.Close()
	}
	long := "claim " + strings.Repeat("a", 250) + "\n"
	if len(long) != 257 {
		t.Fatal(len(long))
	}
	if got, _ := s.ask(t, long); got != "" {
		t.Fatalf("257-byte line answered: %q", got)
	}
	if got, _ := s.ask(t, long[1:]); got != "" {
		t.Fatalf("a line with no command answered: %q", got)
	}
	ok := "claim " + strings.Repeat("a", 249) + "\n"
	if got, _ := s.ask(t, ok); got != "busy no-scope\n" {
		t.Fatalf("control: a 256-byte line is answered, got %q", got)
	}
}

func TestServerDefaults(t *testing.T) {
	s := &Server{}
	if s.maxConns() != 16 || s.lineMax() != 256 || s.firstRequest() != 5*time.Second {
		t.Fatalf("caps %d %d %v, want 16 256 5s", s.maxConns(), s.lineMax(), s.firstRequest())
	}
}

func checkServer(t *testing.T, answer func(line string) string) string {
	t.Helper()
	sock := filepath.Join(shortDir(t), "check.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				line, _ := bufio.NewReader(c).ReadString('\n')
				if a := answer(line); a != "" {
					_, _ = io.WriteString(c, a)
				} else {
					time.Sleep(2 * time.Second)
				}
			}()
		}
	}()
	return sock
}

func TestSocketChecker(t *testing.T) {
	rel := scopePath("r1")
	sock := checkServer(t, func(line string) string {
		switch line {
		case "r1\n":
			return rel + "\n"
		case "r2\n":
			return "none\n"
		case "r3\n":
			return ""
		}
		return "none\n"
	})
	c := SocketChecker{Path: sock}
	if got, err := c.Check(context.Background(), "r1"); err != nil || got != rel {
		t.Fatalf("r1: %q %v", got, err)
	}
	if _, err := c.Check(context.Background(), "r2"); err != ErrNoUnit {
		t.Fatalf("none -> ErrNoUnit, got %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Check(ctx, "r3"); err == nil || err == ErrNoUnit {
		t.Fatalf("silent -> an error that is not none, got %v", err)
	}
	if _, err := (SocketChecker{Path: sock + ".absent"}).Check(context.Background(), "r1"); err == nil || err == ErrNoUnit {
		t.Fatalf("no socket -> unknown, got %v", err)
	}
}
