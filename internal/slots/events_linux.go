//go:build linux

package slots

import (
	"log/slog"
	"os"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	syscallNoFollow = unix.O_NOFOLLOW
	syscallNonBlock = unix.O_NONBLOCK
)

// eventWatcher wakes the sweep when a granted scope's cgroup.events changes.
// A failure leaves the 5 s sweep alone in charge. The inotify fd is
// non-blocking and read through an os.File, so Close wakes the reader
// (the runtime poller) and the fd is closed exactly once, by Close.
type eventWatcher struct {
	file    *os.File
	fd      int
	c       chan struct{}
	mu      sync.Mutex
	closed  bool
	watched map[string]int
	logger  *slog.Logger
	done    chan struct{} // closed when the reader returns
}

func newEventWatcher(logger *slog.Logger) *eventWatcher {
	w := &eventWatcher{fd: -1, c: make(chan struct{}, 1), watched: map[string]int{}, logger: logger}
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		logger.Warn("inotify unavailable; dvitest slots are swept every 5 s only", slog.Any("error", err))
		return w
	}
	w.fd = fd
	w.file = os.NewFile(uintptr(fd), "inotify")
	w.done = make(chan struct{})
	go w.read()
	return w
}

func (w *eventWatcher) read() {
	defer close(w.done)
	buf := make([]byte, 4096)
	for {
		n, err := w.file.Read(buf)
		if err != nil || n <= 0 {
			return
		}
		select {
		case w.c <- struct{}{}:
		default:
		}
	}
}

func (w *eventWatcher) C() <-chan struct{} { return w.c }

// Watch makes the watched set equal paths. After Close it does nothing.
func (w *eventWatcher) Watch(paths []string) {
	if w.fd < 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	want := map[string]bool{}
	for _, p := range paths {
		want[p] = true
		if _, ok := w.watched[p]; ok {
			continue
		}
		wd, err := unix.InotifyAddWatch(w.fd, p, unix.IN_MODIFY|unix.IN_DELETE_SELF|unix.IN_IGNORED)
		if err == nil {
			w.watched[p] = wd
		}
	}
	for p, wd := range w.watched {
		if !want[p] {
			_, _ = unix.InotifyRmWatch(w.fd, uint32(wd))
			delete(w.watched, p)
		}
	}
}

// Close stops the reader and waits for it to return.
func (w *eventWatcher) Close() {
	if w.file == nil {
		return
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	w.mu.Unlock()
	_ = w.file.Close()
	<-w.done
}
