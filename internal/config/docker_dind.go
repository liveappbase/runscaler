package config

import (
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultDinDImage          = "docker:29-dind"
	DefaultDinDStartupTimeout = 120 * time.Second
)

// DockerDaemonMode resolves the explicit mode before the legacy socket-sharing setting.
func (ss *ScaleSetConfig) DockerDaemonMode() string {
	if ss.Docker.DaemonMode != "" {
		return ss.Docker.DaemonMode
	}
	if ss.IsDinD() {
		return "host"
	}
	return "none"
}

func (dc DockerConfig) EffectiveDinDImage() string {
	if dc.DinDImage != "" {
		return dc.DinDImage
	}
	return DefaultDinDImage
}

func (dc DockerConfig) EffectiveDinDStartupTimeout() time.Duration {
	if dc.DinDStartupTimeout != nil {
		return *dc.DinDStartupTimeout
	}
	return DefaultDinDStartupTimeout
}

func (ss *ScaleSetConfig) validateDockerDaemon(mounts []CacheVolumeMount) error {
	switch ss.DockerDaemonMode() {
	case "host", "dind", "none":
	default:
		return fmt.Errorf("docker daemon-mode must be host, dind, or none")
	}
	dc := ss.Docker
	if dc.EffectiveDinDStartupTimeout() <= 0 {
		return fmt.Errorf("docker dind-startup-timeout must be > 0")
	}
	if dc.DinDMemory < 0 || dc.DinDCPU < 0 || dc.DinDPidsLimit < 0 {
		return fmt.Errorf("docker dind resource limits must be >= 0")
	}
	if ss.DockerDaemonMode() != "dind" {
		if len(dc.DinDCapabilities) > 0 || dc.DinDSeccompProfile != "" || dc.DinDNoNewPrivileges {
			return fmt.Errorf("docker dind-capabilities, dind-seccomp-profile and dind-no-new-privileges need daemon-mode = \"dind\"")
		}
		return nil
	}
	for _, c := range dc.DinDCapabilities {
		if _, ok := linuxCapabilities[NormalizeCapability(c)]; !ok {
			return fmt.Errorf("docker dind-capabilities: unknown capability %q", c)
		}
	}
	if p := dc.DinDSeccompProfile; p != "" {
		if len(dc.DinDCapabilities) == 0 {
			return fmt.Errorf("docker dind-seccomp-profile needs dind-capabilities (a privileged daemon has no seccomp)")
		}
		if !filepath.IsAbs(p) || filepath.Clean(p) != p {
			return fmt.Errorf("docker dind-seccomp-profile must be a clean absolute path")
		}
	}
	if dc.Network == "host" || strings.HasPrefix(dc.Network, "container:") {
		return fmt.Errorf("docker dind network must use a private namespace; host and container: modes are unsupported")
	}
	if dc.Platform != "" && !strings.HasPrefix(dc.Platform, "linux/") {
		return fmt.Errorf("docker dind requires a linux platform")
	}
	paths := make([]string, 0, len(mounts)+1)
	if dc.SharedVolume != "" {
		paths = append(paths, dc.SharedVolume)
	}
	for _, mount := range mounts {
		paths = append(paths, mount.Path)
	}
	for i, p := range paths {
		for _, reserved := range []string{"/var/run", "/run", "/var/lib/docker", "/home/runner/_work", "/home/runner/externals"} {
			if dockerPathsOverlap(p, reserved) {
				return fmt.Errorf("docker dind mount %q overlaps reserved path %q", p, reserved)
			}
		}
		for _, other := range paths[:i] {
			if dockerPathsOverlap(p, other) {
				return fmt.Errorf("docker dind mount %q overlaps shared/cache path %q", p, other)
			}
		}
	}
	return nil
}

func dockerPathsOverlap(a, b string) bool {
	return a == b || a == "/" || b == "/" || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// NormalizeCapability returns the Docker spelling of a capability name.
func NormalizeCapability(c string) string {
	return strings.TrimPrefix(strings.ToUpper(c), "CAP_")
}

var linuxCapabilities = map[string]struct{}{}

func init() {
	for _, c := range strings.Fields(`CHOWN DAC_OVERRIDE DAC_READ_SEARCH FOWNER FSETID KILL SETGID SETUID SETPCAP
		LINUX_IMMUTABLE NET_BIND_SERVICE NET_BROADCAST NET_ADMIN NET_RAW IPC_LOCK IPC_OWNER SYS_MODULE SYS_RAWIO
		SYS_CHROOT SYS_PTRACE SYS_PACCT SYS_ADMIN SYS_BOOT SYS_NICE SYS_RESOURCE SYS_TIME SYS_TTY_CONFIG MKNOD
		LEASE AUDIT_WRITE AUDIT_CONTROL SETFCAP MAC_OVERRIDE MAC_ADMIN SYSLOG WAKE_ALARM BLOCK_SUSPEND AUDIT_READ
		PERFMON BPF CHECKPOINT_RESTORE`) {
		linuxCapabilities[c] = struct{}{}
	}
}
