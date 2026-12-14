package config

import (
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
)

func loadSlotsTOML(t *testing.T, body string) Config {
	t.Helper()
	v := viper.New()
	v.SetConfigType("toml")
	if err := v.ReadConfig(strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(v)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestSlotsConfig(t *testing.T) {
	cfg := loadSlotsTOML(t, `
[slots]
socket = "/run/ci-slots/broker.sock"
off-file = "/home/ci-rs/.config/runner/dvitest-off"
slot-cpus = 8
slot-memory-mib = 12288
[[scaleset]]
name = "gate"
`)
	if len(cfg.Warnings) != 0 {
		t.Fatalf("warnings: %v", cfg.Warnings)
	}
	cfg.LogLevel, cfg.LogFormat = "info", "text"
	s := cfg.Slots
	if !s.Enabled() || s.Socket != "/run/ci-slots/broker.sock" || s.SlotCPUs != 8 || s.SlotMemoryMiB != 12288 || s.OffFile != "/home/ci-rs/.config/runner/dvitest-off" {
		t.Fatalf("decoded %+v", s)
	}
	if s.DVitestOff() || s.LeaseMax() != 90*time.Minute || s.GrantedDir() != "/run/ci-slots/granted" {
		t.Fatalf("defaults: off=%v lease=%v granted=%q", s.DVitestOff(), s.LeaseMax(), s.GrantedDir())
	}
	if err := cfg.ValidateGlobal(); err != nil {
		t.Fatal(err)
	}
	if (SlotsConfig{}).Enabled() {
		t.Fatal("no [slots] -> no pool")
	}
	for _, tt := range []struct {
		name   string
		modify func(*SlotsConfig)
	}{
		{"relative socket", func(s *SlotsConfig) { s.Socket = "broker.sock" }},
		{"dvitest word", func(s *SlotsConfig) { s.DVitest = "maybe" }},
		{"no slot cpus", func(s *SlotsConfig) { s.SlotCPUs = 0 }},
		{"no slot memory", func(s *SlotsConfig) { s.SlotMemoryMiB = 0 }},
		{"lease", func(s *SlotsConfig) { s.LeaseMaxMin = -1 }},
		{"relative off-file", func(s *SlotsConfig) { s.OffFile = "off" }},
	} {
		c := cfg
		tt.modify(&c.Slots)
		if err := c.ValidateGlobal(); err == nil || !strings.Contains(err.Error(), "slots") {
			t.Errorf("%s: %v", tt.name, err)
		}
	}
	off := cfg
	off.Slots.DVitest = "off"
	if !off.Slots.DVitestOff() {
		t.Fatal("dvitest = off")
	}
}

func TestPriority(t *testing.T) {
	cfg := loadSlotsTOML(t, `
[[scaleset]]
name = "mac"
priority = "high"
`)
	if got := cfg.ResolveScaleSets()[0].Priority; got != "high" {
		t.Fatalf("priority %q", got)
	}
	for _, tt := range []struct {
		priority string
		pool     int
		ok       bool
	}{
		{"high", 0, true}, {"high", 1, false}, {"normal", 1, true}, {"", 1, true}, {"urgent", 0, false},
	} {
		ss := validScaleSetConfig()
		validTart(&ss)
		ss.Priority = tt.priority
		ss.Tart.PoolSize = tt.pool
		err := ss.Validate()
		if (err == nil) != tt.ok {
			t.Errorf("priority %q pool-size %d: %v", tt.priority, tt.pool, err)
		}
	}
}

// hold-seconds: how long dvitest waits after a slot frees; default 20,
// 0 = off, 0..120.
func TestSlotsHoldSeconds(t *testing.T) {
	base := `
[slots]
socket = "/run/ci-slots/broker.sock"
slot-cpus = 8
slot-memory-mib = 12288
`
	if got := loadSlotsTOML(t, base).Slots.Hold(); got != 20*time.Second {
		t.Fatalf("default hold %v, want 20s", got)
	}
	for _, tt := range []struct {
		value string
		want  time.Duration
		ok    bool
	}{
		{"0", 0, true}, {"1", time.Second, true}, {"120", 120 * time.Second, true}, {"121", 0, false}, {"-1", 0, false},
	} {
		cfg := loadSlotsTOML(t, base+"hold-seconds = "+tt.value+"\n")
		cfg.LogLevel, cfg.LogFormat = "info", "text"
		err := cfg.ValidateGlobal()
		if (err == nil) != tt.ok || (err != nil && !strings.Contains(err.Error(), "hold-seconds")) {
			t.Errorf("hold-seconds %s: %v", tt.value, err)
			continue
		}
		if tt.ok && cfg.Slots.Hold() != tt.want {
			t.Errorf("hold-seconds %s: %v, want %v", tt.value, cfg.Slots.Hold(), tt.want)
		}
	}
}

// hold-max-seconds caps how long the hold waits for a CI set that has not
// polled since the release: default 120, at least hold-seconds, at most 600.
func TestSlotsHoldMaxSeconds(t *testing.T) {
	base := "[slots]\nsocket = \"/run/ci-slots/broker.sock\"\nslot-cpus = 8\nslot-memory-mib = 12288\n"
	if got := loadSlotsTOML(t, base).Slots.HoldMax(); got != 120*time.Second {
		t.Fatalf("default hold-max: %v, want 120 s", got)
	}
	for _, tt := range []struct {
		extra string
		ok    bool
		want  time.Duration
	}{
		{"hold-max-seconds = 600\n", true, 600 * time.Second},
		{"hold-max-seconds = 20\n", true, 20 * time.Second},
		{"hold-max-seconds = 19\n", false, 0},
		{"hold-max-seconds = 601\n", false, 0},
		{"hold-seconds = 0\nhold-max-seconds = 0\n", true, 0},
		{"hold-seconds = 30\n", true, 120 * time.Second},
		{"hold-seconds = 30\nhold-max-seconds = 29\n", false, 0},
	} {
		cfg := loadSlotsTOML(t, base+tt.extra)
		errs := cfg.Slots.ValidationErrors()
		if tt.ok != (len(errs) == 0) {
			t.Errorf("%q: errors %v, want ok=%v", tt.extra, errs, tt.ok)
		}
		if tt.ok && cfg.Slots.HoldMax() != tt.want {
			t.Errorf("%q: hold-max %v, want %v", tt.extra, cfg.Slots.HoldMax(), tt.want)
		}
	}
}
