package slots

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"syscall"
	"time"
)

// Server serves the broker socket: one line in, one line out, closed.
type Server struct {
	Pool         *Pool
	Logger       *slog.Logger
	MaxConns     int
	LineMax      int
	FirstRequest time.Duration
}

func (s *Server) maxConns() int {
	if s.MaxConns > 0 {
		return s.MaxConns
	}
	return 16
}

func (s *Server) lineMax() int {
	if s.LineMax > 0 {
		return s.LineMax
	}
	return 256
}

func (s *Server) firstRequest() time.Duration { return orDefault(s.FirstRequest, 5*time.Second) }

// Listen makes the socket at path, mode 0660; its group comes from the
// setgid directory it sits in. A stale socket left by a crash is replaced.
func Listen(path string) (*net.UnixListener, error) {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%s exists and is not a socket", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	ln.SetUnlinkOnClose(true)
	if err := os.Chmod(path, 0o660); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

// Acceptor is the socket's listener (*net.UnixListener).
type Acceptor interface {
	AcceptUnix() (*net.UnixConn, error)
	Close() error
}

// Serve answers connections until ctx ends.
func (s *Server) Serve(ctx context.Context, ln Acceptor) error {
	if s.Logger == nil {
		s.Logger = slog.New(slog.DiscardHandler)
	}
	go func() { <-ctx.Done(); _ = ln.Close() }()
	sem := make(chan struct{}, s.maxConns())
	var wait time.Duration
	for {
		c, err := ln.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !transientAccept(err) {
				_ = ln.Close()
				return err
			}
			wait = min(max(2*wait, 5*time.Millisecond), time.Second)
			s.Logger.Warn("Slot pool socket: accept failed; retrying", slog.Duration("retryIn", wait), slog.Any("error", err))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(wait):
			}
			continue
		}
		wait = 0
		select {
		case sem <- struct{}{}:
		default:
			_ = c.Close()
			continue
		}
		go func() {
			defer func() { <-sem }()
			s.handle(ctx, c)
		}()
	}
}

// transientAccept: an accept error that passes (no file descriptor left, a
// connection aborted before it was accepted, a timeout). Any other ends
// the socket.
func transientAccept(err error) bool {
	var ne net.Error
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) || errors.Is(err, syscall.ECONNABORTED) ||
		(errors.As(err, &ne) && ne.Timeout())
}

func (s *Server) handle(ctx context.Context, c *net.UnixConn) {
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(s.firstRequest()))
	line, err := bufio.NewReaderSize(io.LimitReader(c, int64(s.lineMax())+1), s.lineMax()+1).ReadString('\n')
	if err != nil || len(line) > s.lineMax() {
		return
	}
	_ = c.SetReadDeadline(time.Time{})
	var answer string
	cmd, arg, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
	switch {
	case cmd == "state" && arg == "":
		answer = s.Pool.State()
	case cmd == "claim":
		peer, err := peerOf(c)
		if err != nil {
			s.Logger.Warn("dvitest claim: no peer credentials", slog.Any("error", err))
			answer = busy(BusyUnknown)
		} else {
			answer = s.Pool.Claim(ctx, arg, peer)
		}
	default:
		return
	}
	_ = c.SetWriteDeadline(time.Now().Add(s.firstRequest()))
	_, _ = io.WriteString(c, answer+"\n")
}

// SocketChecker asks the root check socket.
type SocketChecker struct{ Path string }

// Check sends the run-id and reads the ControlGroup or none.
func (c SocketChecker) Check(ctx context.Context, runID string) (string, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", c.Path)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stop()
	if _, err := io.WriteString(conn, runID+"\n"); err != nil {
		return "", err
	}
	line, err := bufio.NewReader(io.LimitReader(conn, 4096)).ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("check answered no line: %w", err)
	}
	line = strings.TrimSuffix(line, "\n")
	if line == "none" {
		return "", ErrNoUnit
	}
	if !strings.HasPrefix(line, "/") {
		return "", fmt.Errorf("check answered %q", line)
	}
	return line, nil
}
