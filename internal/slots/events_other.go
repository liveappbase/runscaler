//go:build !linux

package slots

import (
	"log/slog"
	"syscall"
)

const (
	syscallNoFollow = syscall.O_NOFOLLOW
	syscallNonBlock = syscall.O_NONBLOCK
)

// eventWatcher has no cgroup.events to watch off Linux; the 5 s sweep stands.
type eventWatcher struct{ c chan struct{} }

func newEventWatcher(*slog.Logger) *eventWatcher { return &eventWatcher{c: make(chan struct{})} }
func (w *eventWatcher) C() <-chan struct{}       { return w.c }
func (w *eventWatcher) Watch([]string)           {}
func (w *eventWatcher) Close()                   {}
