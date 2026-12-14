package slots

// Pins Serve's accept errors (Codex r2 P2-5): a transient one (no file
// descriptor left, an aborted connection, a timeout) backs off and serves
// on; any other closes the listener and returns, so the manager stops.

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// flakyListener answers the queued errors first, then the real listener.
type flakyListener struct {
	*net.UnixListener
	mu     sync.Mutex
	errs   []error
	closed bool
}

func (l *flakyListener) AcceptUnix() (*net.UnixConn, error) {
	l.mu.Lock()
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		l.mu.Unlock()
		return nil, err
	}
	l.mu.Unlock()
	return l.UnixListener.AcceptUnix()
}

func (l *flakyListener) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	return l.UnixListener.Close()
}

func flaky(t *testing.T, f *fixture, errs ...error) (*flakyListener, string, chan error) {
	t.Helper()
	sock := filepath.Join(shortDir(t), "broker.sock")
	ln, err := Listen(sock)
	if err != nil {
		t.Fatal(err)
	}
	fl := &flakyListener{UnixListener: ln, errs: errs}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- (&Server{Pool: f.pool}).Serve(ctx, fl) }()
	t.Cleanup(func() { cancel(); <-done })
	return fl, sock, done
}

func TestATransientAcceptErrorKeepsServing(t *testing.T) {
	f := newFixture(t, 2).ready()
	_, sock, done := flaky(t, f, syscall.EMFILE, syscall.ENFILE, syscall.ECONNABORTED)
	s := &served{fixture: f, sock: sock}
	if got, err := s.ask(t, "state\n"); err != nil || got != "0 0 0 2\n" {
		t.Fatalf("after EMFILE, ENFILE, ECONNABORTED: %q %v; want state answered", got, err)
	}
	select {
	case err := <-done:
		t.Fatalf("Serve ended on a transient error: %v", err)
	default:
	}
}

func TestATerminalAcceptErrorClosesAndReturns(t *testing.T) {
	f := newFixture(t, 2).ready()
	bad := errors.New("accept: invalid argument")
	fl, _, done := flaky(t, f, bad)
	select {
	case err := <-done:
		if !errors.Is(err, bad) {
			t.Fatalf("Serve returned %v, want the accept error", err)
		}
		done <- err // for the cleanup
	case <-time.After(2 * time.Second):
		t.Fatal("a terminal accept error must end Serve")
	}
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if !fl.closed {
		t.Fatal("a terminal accept error must close the listener")
	}
}
