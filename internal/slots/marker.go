// Package slots serves dvitest's claims on the host's one slot pool. A
// dvitest lease is the run's populated dvt-<run-id>.scope cgroup; the grant
// marker records which scope got a slot, so a restart counts it again.
package slots

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// MarkerMaxBytes bounds a marker read, the same bound the root reaper uses.
const MarkerMaxBytes = 256

// FormatMarker is the one line a grant marker holds: the cgroup path relative
// to /sys/fs/cgroup as /proc/<pid>/cgroup gives it after "0::", a space, the
// cgroup directory's inode, a newline.
func FormatMarker(cgroupPath string, inode uint64) []byte {
	return []byte(cgroupPath + " " + strconv.FormatUint(inode, 10) + "\n")
}

var errMalformedMarker = errors.New("malformed grant marker")

// ParseMarker reads FormatMarker's line back.
func ParseMarker(b []byte) (cgroupPath string, inode uint64, err error) {
	if len(b) > MarkerMaxBytes || len(b) == 0 || b[len(b)-1] != '\n' {
		return "", 0, errMalformedMarker
	}
	line := string(b[:len(b)-1])
	path, num, ok := strings.Cut(line, " ")
	if !ok || !strings.HasPrefix(path, "/") || strings.ContainsAny(path, " \n") || strings.ContainsAny(num, " \n") {
		return "", 0, errMalformedMarker
	}
	inode, err = strconv.ParseUint(num, 10, 64)
	if err != nil {
		return "", 0, errMalformedMarker
	}
	return path, inode, nil
}

// WriteMarker creates dir/runID with O_EXCL. A record ParseMarker would
// refuse is never written, and a failed write or close removes the file, so
// every marker on disk reads back.
func WriteMarker(dir, runID, cgroupPath string, inode uint64) error {
	record := FormatMarker(cgroupPath, inode)
	if len(record) > MarkerMaxBytes {
		return fmt.Errorf("grant marker record is %d bytes, over %d", len(record), MarkerMaxBytes)
	}
	name := filepath.Join(dir, runID)
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(record); err != nil {
		_ = f.Close()
		_ = os.Remove(name)
		return fmt.Errorf("write grant marker: %w", err)
	}
	if err := closeMarker(f); err != nil {
		_ = os.Remove(name)
		return fmt.Errorf("close grant marker: %w", err)
	}
	return nil
}

// closeMarker is a seam: a test makes the close fail.
var closeMarker = (*os.File).Close
