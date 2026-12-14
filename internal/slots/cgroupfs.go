package slots

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ErrNoUnit is the check's `none`.
var ErrNoUnit = errors.New("no such dvtest unit")

// FS reads cgroupfs and /proc under roots, so tests use a fake tree.
type FS struct {
	CgroupRoot string
	ProcRoot   string
}

// DefaultFS is the real host.
var DefaultFS = FS{CgroupRoot: "/sys/fs/cgroup", ProcRoot: "/proc"}

// peerCgroup is the unified-hierarchy path of pid, after "0::".
func (fs FS) peerCgroup(pid int) (string, error) {
	b, err := os.ReadFile(filepath.Join(fs.ProcRoot, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if path, ok := strings.CutPrefix(line, "0::"); ok {
			return path, nil
		}
	}
	return "", errors.New("no unified cgroup line")
}

type scopeState int

const (
	scopePopulated scopeState = iota
	scopeEmpty
	scopeGone
)

// state reads cgroup.events. Only "populated 0" is empty and only a missing
// directory is gone; every other error counts as populated (fail closed).
func (fs FS) state(rel string) scopeState {
	f, err := os.Open(filepath.Join(fs.CgroupRoot, rel, "cgroup.events"))
	if err != nil {
		if errors.Is(err, errNotExist) {
			if _, statErr := os.Stat(filepath.Join(fs.CgroupRoot, rel)); errors.Is(statErr, errNotExist) {
				return scopeGone
			}
		}
		return scopePopulated
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if v, ok := strings.CutPrefix(s.Text(), "populated "); ok && v == "0" {
			return scopeEmpty
		}
	}
	return scopePopulated
}

var errNotExist = fs.ErrNotExist

// populated: cgroup.events reads "populated 1". Anything else, an unreadable
// file included, is not (the grant fails closed; the sweep's state does not).
func (fs FS) populated(rel string) bool {
	b, err := os.ReadFile(filepath.Join(fs.CgroupRoot, rel, "cgroup.events"))
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.TrimSpace(line) == "populated 1" {
			return true
		}
	}
	return false
}

// limits are the scope's cpu.max quota in cpus and memory.max in bytes; a
// "max" or unreadable value is an error.
func (fs FS) limits(rel string) (cpus float64, memory int64, err error) {
	dir := filepath.Join(fs.CgroupRoot, rel)
	cpu, err := os.ReadFile(filepath.Join(dir, "cpu.max"))
	if err != nil {
		return 0, 0, err
	}
	fields := strings.Fields(string(cpu))
	if len(fields) != 2 {
		return 0, 0, fmt.Errorf("cpu.max %q not set", cpu)
	}
	quota, err1 := strconv.ParseInt(fields[0], 10, 64)
	period, err2 := strconv.ParseInt(fields[1], 10, 64)
	if err1 != nil || err2 != nil || quota <= 0 || period <= 0 {
		return 0, 0, fmt.Errorf("cpu.max %q not set", cpu)
	}
	mem, err := os.ReadFile(filepath.Join(dir, "memory.max"))
	if err != nil {
		return 0, 0, err
	}
	memory, err = strconv.ParseInt(strings.TrimSpace(string(mem)), 10, 64)
	if err != nil || memory <= 0 {
		return 0, 0, fmt.Errorf("memory.max %q not set", mem)
	}
	return float64(quota) / float64(period), memory, nil
}
