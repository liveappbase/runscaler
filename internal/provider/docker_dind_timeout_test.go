package provider

import (
	"strings"
	"testing"
	"time"
)

// The opt-in TestDinDDockerIntegration runs a caller's job script (RUNSCALER_DIND_JOB_SCRIPT) inside its one deadline;
// a real CI job's Docker steps take far longer than the 10-minute default, so RUNSCALER_DIND_TIMEOUT may raise it. A
// raised deadline must fit inside go test's own (-timeout): past it the binary panics and no cleanup runs.
func TestDinDIntegrationTimeout(t *testing.T) {
	now := time.Date(2026, 12, 17, 3, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		in       string
		deadline time.Duration // from now; 0 = no go test deadline (-timeout 0)
		want     time.Duration
		bad      string // a part of the wanted error; "" = no error
	}{
		{"", 0, 10 * time.Minute, ""},
		{"", 10 * time.Minute, 10 * time.Minute, ""}, // unset keeps the old behaviour under go test's default
		{"90m", 0, 90 * time.Minute, ""},
		{"2h", 0, 2 * time.Hour, ""},
		{"24h", 0, 24 * time.Hour, ""},
		{"90m", 2 * time.Hour, 90 * time.Minute, ""},
		{"90m", 10 * time.Minute, 0, "-timeout"},
		{"90m", 92 * time.Minute, 0, "-timeout"},                                      // no room for the cleanup
		{"90m", 90*time.Minute + dinDIntegrationCleanup, 90 * time.Minute, ""},        // the margin exactly
		{"90m", 90*time.Minute + dinDIntegrationCleanup - time.Second, 0, "-timeout"}, // one second short
		{"90m", 95*time.Minute - time.Second, 0, "-timeout"},                          // the margin is 5 minutes
		{"24h0m1s", 0, 0, "at most 24h"},
		{"0", 0, 0, "more than 0"},
		{"-5m", 0, 0, "more than 0"},
		{"90", 0, 0, "RUNSCALER_DIND_TIMEOUT"},
		{"ninety", 0, 0, "RUNSCALER_DIND_TIMEOUT"},
		{"25h", 0, 0, "at most 24h"},
	} {
		deadline, ok := now.Add(c.deadline), c.deadline != 0
		got, err := dinDIntegrationTimeout(func(string) string { return c.in }, now, deadline, ok)
		if c.bad != "" {
			if err == nil || !strings.Contains(err.Error(), c.bad) {
				t.Errorf("%q (deadline %v): got %v, %v; want an error with %q", c.in, c.deadline, got, err, c.bad)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%q (deadline %v): got %v, %v; want %v", c.in, c.deadline, got, err, c.want)
		}
	}
}
