//go:build linux

package slots

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Close ends the inotify reader: it must not stay blocked on a closed fd
// whose number the process can reuse for another file.
func TestEventWatcherReaderExitsOnClose(t *testing.T) {
	w := newEventWatcher(slog.New(slog.DiscardHandler))
	if w.done == nil {
		t.Skip("inotify unavailable here")
	}
	events := filepath.Join(t.TempDir(), "cgroup.events")
	if err := os.WriteFile(events, []byte("populated 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	w.Watch([]string{events})
	if err := os.WriteFile(events, []byte("populated 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case <-w.C():
	case <-time.After(2 * time.Second):
		t.Fatal("control: a change must wake the sweep")
	}
	select {
	case <-w.done:
		t.Fatal("control: the reader runs until Close")
	default:
	}
	w.Close()
	select {
	case <-w.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the inotify reader did not exit after Close")
	}
	w.Watch([]string{events}) // after Close: a no-op, never a closed fd
}
