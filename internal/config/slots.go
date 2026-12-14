package config

import (
	"fmt"
	"path/filepath"
	"time"
)

// SlotsConfig is the [slots] table: the broker serves the host's one slot
// pool to dvitest on a Unix socket. No socket, no pool.
type SlotsConfig struct {
	Socket        string `mapstructure:"socket"`
	DVitest       string `mapstructure:"dvitest"` // on (default) or off
	OffFile       string `mapstructure:"off-file"`
	LeaseMaxMin   int    `mapstructure:"lease-max-min"`
	SlotCPUs      int    `mapstructure:"slot-cpus"`
	SlotMemoryMiB int64  `mapstructure:"slot-memory-mib"`
	// HoldSeconds: after a slot frees, dvitest claims answer busy
	// ci-waiting this long, so the CI sets can advertise the slot and
	// GitHub can assign a job queued there. Unset = 20; 0 = off.
	HoldSeconds *int `mapstructure:"hold-seconds"`
	// HoldMaxSeconds: the hold also waits until every CI set that can use
	// a slot has had a poll with the freed slot (answered and applied, or
	// at GitHub 5 s with no answer yet), at most this long after the
	// release. Unset = 120; at least hold-seconds, at most 600.
	HoldMaxSeconds *int `mapstructure:"hold-max-seconds"`
}

// DefaultHoldSeconds is hold-seconds when unset; MaxHoldSeconds bounds it.
// DefaultHoldMaxSeconds and MaxHoldMaxSeconds are hold-max-seconds'.
const (
	DefaultHoldSeconds    = 20
	MaxHoldSeconds        = 120
	DefaultHoldMaxSeconds = 120
	MaxHoldMaxSeconds     = 600
)

// HoldMax is hold-max-seconds as a duration.
func (s SlotsConfig) HoldMax() time.Duration {
	if s.HoldMaxSeconds == nil {
		return DefaultHoldMaxSeconds * time.Second
	}
	return time.Duration(*s.HoldMaxSeconds) * time.Second
}

// Hold is hold-seconds as a duration.
func (s SlotsConfig) Hold() time.Duration {
	if s.HoldSeconds == nil {
		return DefaultHoldSeconds * time.Second
	}
	return time.Duration(*s.HoldSeconds) * time.Second
}

// DefaultLeaseMaxMin is how long a dvitest lease may run before it is flagged.
const DefaultLeaseMaxMin = 90

// Enabled reports whether the pool's socket is served.
func (s SlotsConfig) Enabled() bool { return s.Socket != "" }

// DVitestOff reports dvitest = "off".
func (s SlotsConfig) DVitestOff() bool { return s.DVitest == "off" }

// LeaseMax is lease-max-min as a duration.
func (s SlotsConfig) LeaseMax() time.Duration {
	if s.LeaseMaxMin > 0 {
		return time.Duration(s.LeaseMaxMin) * time.Minute
	}
	return DefaultLeaseMaxMin * time.Minute
}

// GrantedDir holds the grant markers, beside the socket.
func (s SlotsConfig) GrantedDir() string { return filepath.Join(filepath.Dir(s.Socket), "granted") }

// ValidationErrors checks [slots] when it is enabled.
func (s SlotsConfig) ValidationErrors() []error {
	if !s.Enabled() {
		return nil
	}
	var out []error
	add := func(format string, a ...any) { out = append(out, fmt.Errorf("slots: "+format, a...)) }
	if !filepath.IsAbs(s.Socket) || filepath.Clean(s.Socket) != s.Socket {
		add("socket must be a clean absolute path")
	}
	switch s.DVitest {
	case "", "on", "off":
	default:
		add("dvitest must be on or off")
	}
	if s.OffFile != "" && !filepath.IsAbs(s.OffFile) {
		add("off-file must be an absolute path")
	}
	if s.LeaseMaxMin < 0 {
		add("lease-max-min must be >= 0")
	}
	if s.HoldSeconds != nil && (*s.HoldSeconds < 0 || *s.HoldSeconds > MaxHoldSeconds) {
		add("hold-seconds must be between 0 and %d", MaxHoldSeconds)
	}
	if s.HoldMax() < s.Hold() || s.HoldMax() > MaxHoldMaxSeconds*time.Second {
		add("hold-max-seconds must be between hold-seconds and %d", MaxHoldMaxSeconds)
	}
	if s.SlotCPUs <= 0 || s.SlotMemoryMiB <= 0 {
		add("slot-cpus and slot-memory-mib must be > 0")
	}
	return out
}
