package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	dockerclient "github.com/moby/moby/client"

	"github.com/ysya/runscaler/internal/config"
	"github.com/ysya/runscaler/internal/shell"
)

func (p *DockerProvider) persistentMounts() []mount.Mount {
	var mounts []mount.Mount
	if p.sharedVolume != "" {
		mounts = append(mounts, mount.Mount{Type: mount.TypeVolume, Source: p.sharedVolumeName, Target: p.sharedVolume})
	}
	for _, v := range p.cacheVolumes {
		mounts = append(mounts, mount.Mount{Type: mount.TypeVolume, Source: v.Volume, Target: v.Path})
	}
	return mounts
}

func (p *DockerProvider) startDinDInstance(ctx context.Context, name, jit string) (runnerID string, retErr error) {
	client := p.dockerClient
	ctx, cancel := context.WithTimeout(ctx, p.dindConfig.EffectiveDinDStartupTimeout())
	defer cancel()
	if err := p.ensureRunnerImage(ctx); err != nil {
		return "", err
	}
	if err := p.ensureDockerImage(ctx, p.dindConfig.EffectiveDinDImage()); err != nil {
		return "", fmt.Errorf("prepare DinD daemon image: %w", err)
	}
	instance := uuid.NewString()
	prefix := "runscaler-dind-" + instance
	defer func() {
		if retErr != nil {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cleanupCancel()
			if err := RemoveDinDInstance(cleanupCtx, client, instance, p.logger); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("rollback DinD instance %s: %w", instance, err))
			}
		}
	}()
	volumes := map[string]string{}
	for _, role := range []string{"data", "socket", "work", "externals"} {
		v, err := client.VolumeCreate(ctx, dockerclient.VolumeCreateOptions{Name: prefix + "-" + role, Labels: dindLabels(instance, role)})
		if err != nil {
			return "", fmt.Errorf("create DinD %s volume: %w", role, err)
		}
		volumes[role] = v.Volume.Name
	}
	vm := func(role, target string) mount.Mount {
		return mount.Mount{Type: mount.TypeVolume, Source: volumes[role], Target: target, VolumeOptions: &mount.VolumeOptions{NoCopy: true}}
	}
	// The initializer runs as root, so it also takes ownership of the shared and cache volumes: under a daemon with
	// no-new-privileges the runner's own sudo cannot. It mounts them at the runner's paths, with copy allowed, so a
	// fresh volume is seeded from the runner image exactly as the runner would seed it.
	initMounts := []mount.Mount{vm("work", "/dind-work"), vm("externals", "/dind-externals")}
	var owned []string
	for _, m := range p.persistentMounts() {
		initMounts = append(initMounts, m)
		owned = append(owned, m.Target)
	}
	initCmd := dinDInitCommand(owned)
	init, err := client.ContainerCreate(ctx, dockerclient.ContainerCreateOptions{
		Name: prefix + "-init", Platform: p.platform,
		Config: &container.Config{
			Image: p.runnerImage, User: "0", Entrypoint: []string{"sh", "-c"},
			Cmd:    []string{initCmd},
			Labels: dindLabels(instance, "init"),
		},
		HostConfig: &container.HostConfig{
			Mounts:    initMounts,
			Resources: p.containerResources(), NetworkMode: "none",
		},
	})
	if err != nil {
		return "", fmt.Errorf("create DinD initializer: %w", err)
	}
	if _, err = client.ContainerStart(ctx, init.ID, dockerclient.ContainerStartOptions{}); err != nil {
		return "", fmt.Errorf("start DinD initializer: %w", err)
	}
	if err = waitDinDInitializer(ctx, client, init.ID); err != nil {
		return "", err
	}
	if _, err = client.ContainerRemove(ctx, init.ID, dockerclient.ContainerRemoveOptions{RemoveVolumes: true}); err != nil {
		return "", fmt.Errorf("remove DinD initializer: %w", err)
	}
	socket := vm("socket", "/var/run")
	work := vm("work", "/home/runner/_work")
	externals := vm("externals", "/home/runner/externals")
	externals.ReadOnly = true
	daemonMounts := []mount.Mount{vm("data", "/var/lib/docker"), socket, work, externals}
	for _, m := range p.persistentMounts() {
		// Only the runner image may seed a fresh tool cache. Mounting the
		// daemon image first must not copy its unrelated files into that cache.
		m.VolumeOptions = &mount.VolumeOptions{NoCopy: true}
		daemonMounts = append(daemonMounts, m)
	}
	limits := container.Resources{Memory: int64(p.dindConfig.DinDMemory) * 1024 * 1024, NanoCPUs: int64(p.dindConfig.DinDCPU) * 1_000_000_000}
	if p.dindConfig.DinDPidsLimit > 0 {
		limit := p.dindConfig.DinDPidsLimit
		limits.PidsLimit = &limit
	}
	// a private cgroup namespace, whatever the host daemon's default: the daemon (and the narrow one's fresh cgroup2
	// mount) sees only its own subtree
	daemonHost := &container.HostConfig{Mounts: daemonMounts, Resources: limits, CgroupnsMode: "private"}
	if err := p.applyDinDDaemonSecurity(daemonHost); err != nil {
		return "", err
	}
	if p.network != "" {
		daemonHost.NetworkMode = container.NetworkMode(p.network)
	}
	daemonEntrypoint, err := p.dinDDaemonEntrypoint(ctx, daemonHost.Privileged)
	if err != nil {
		return "", err
	}
	daemon, err := client.ContainerCreate(ctx, dockerclient.ContainerCreateOptions{
		Name: prefix + "-daemon", Platform: p.platform,
		Config: &container.Config{
			Image:      p.dindConfig.EffectiveDinDImage(),
			Entrypoint: daemonEntrypoint,
			Cmd:        []string{"dockerd", "--host=unix:///var/run/docker.sock", "--group=123"},
			Labels:     dindLabels(instance, "daemon"),
			Healthcheck: &container.HealthConfig{
				Test:     []string{"CMD", "docker", "--host=unix:///var/run/docker.sock", "info"},
				Interval: time.Second, Timeout: 5 * time.Second, Retries: 120,
			},
		},
		HostConfig: daemonHost,
	})
	if err != nil {
		return "", fmt.Errorf("create DinD daemon: %w", err)
	}
	if _, err = client.ContainerStart(ctx, daemon.ID, dockerclient.ContainerStartOptions{}); err != nil {
		return "", fmt.Errorf("start DinD daemon: %w", err)
	}
	if err = waitDinDReady(ctx, client, daemon.ID); err != nil {
		return "", err
	}
	runnerMounts := append([]mount.Mount{socket, work}, p.persistentMounts()...)
	var targets []string
	for _, m := range p.persistentMounts() {
		targets = append(targets, m.Target)
	}
	env := append(p.buildContainerEnv(jit), "DOCKER_HOST=unix:///var/run/docker.sock")
	labels := dindLabels(instance, "runner")
	labels[ManagedByLabel] = ManagedByValue
	runner, err := client.ContainerCreate(ctx, dockerclient.ContainerCreateOptions{
		Name: name, Platform: p.platform,
		Config: &container.Config{
			Image: p.runnerImage, User: "runner", Cmd: runnerCmd(targets, p.actionsCacheURL != ""), Env: env, Labels: labels,
		},
		HostConfig: &container.HostConfig{
			Mounts: runnerMounts, GroupAdd: []string{"123"},
			NetworkMode:  container.NetworkMode("container:" + daemon.ID),
			CgroupnsMode: "private",
			Resources:    p.containerResources(), SecurityOpt: []string{"label:disable"},
		},
	})
	if err != nil {
		return "", fmt.Errorf("create DinD runner: %w", err)
	}
	// Labels cannot be changed on existing containers or volumes. A tiny
	// ownership volume persists the ID->group mapping before the runner starts.
	owner := dindLabels(instance, "owner")
	owner[dindRunnerLabel] = runner.ID
	if _, err = client.VolumeCreate(ctx, dockerclient.VolumeCreateOptions{Name: prefix + "-owner", Labels: owner}); err != nil {
		return "", fmt.Errorf("record DinD ownership: %w", err)
	}
	if _, err = client.ContainerStart(ctx, runner.ID, dockerclient.ContainerStartOptions{}); err != nil {
		return "", fmt.Errorf("start DinD runner: %w", err)
	}
	p.logger.Debug("Runner started with private Docker daemon", slog.String("name", name), slog.String("containerID", runner.ID), slog.String("instance", instance))
	return runner.ID, nil
}

// applyDinDDaemonSecurity keeps today's privileged daemon unless the set lists
// capabilities; then the daemon gets exactly those, the set's seccomp profile
// and unmasked /proc paths.
func (p *DockerProvider) applyDinDDaemonSecurity(h *container.HostConfig) error {
	dc := p.dindConfig
	if dc.DinDNoNewPrivileges {
		h.SecurityOpt = append(h.SecurityOpt, "no-new-privileges=true")
	}
	if len(dc.DinDCapabilities) == 0 {
		h.Privileged = true
		return nil
	}
	h.CapDrop = []string{"ALL"}
	for _, c := range dc.DinDCapabilities {
		h.CapAdd = append(h.CapAdd, config.NormalizeCapability(c))
	}
	h.MaskedPaths, h.ReadonlyPaths = []string{}, []string{}
	if dc.DinDSeccompProfile != "" {
		profile, err := os.ReadFile(dc.DinDSeccompProfile)
		if err != nil {
			return fmt.Errorf("read DinD seccomp profile: %w", err)
		}
		if !json.Valid(profile) {
			return fmt.Errorf("DinD seccomp profile %s is not JSON", dc.DinDSeccompProfile)
		}
		h.SecurityOpt = append(h.SecurityOpt, "seccomp="+string(profile))
	}
	return nil
}

// dinDInitCommand is the initializer's shell text: the work and externals folders, then each persistent volume.
func dinDInitCommand(targets []string) string {
	initCmd := `chown 1001:123 /dind-work /dind-externals && cp -a /home/runner/externals/. /dind-externals/`
	if len(targets) == 0 {
		return initCmd
	}
	// Taking ownership is best effort, as the runner's own fix_own was: a volume that cannot be chowned (for example
	// root_squash) must not stop every start; a job that cannot write it fails visibly instead.
	var own strings.Builder
	own.WriteString(`own_volume() { [ "$(stat -c %u "$1")" = 1001 ] || { echo "taking ownership of $1"; chown -R 1001:123 "$1"; }; }; ` + initCmd + " && {")
	for _, target := range targets {
		fmt.Fprintf(&own, " own_volume %s;", shell.Quote(target))
	}
	own.WriteString(" :; }")
	return own.String()
}

func waitDinDInitializer(ctx context.Context, client DockerAPI, id string) error {
	result, err := waitContainerResult(ctx, client, id)
	if err != nil && ctx.Err() != nil {
		return withDinDLog(ctx, client, id, fmt.Errorf("wait for DinD initializer: %w", err))
	}
	if err != nil {
		return fmt.Errorf("wait for DinD initializer: %w", err)
	}
	if result.StatusCode != 0 {
		return withDinDLog(ctx, client, id, fmt.Errorf("DinD initializer exited with code %d", result.StatusCode))
	}
	return nil
}

// dinDLogTailBytes bounds the log text an error carries; the newest bytes are kept, because the reason a daemon or
// initializer stopped is in its last lines.
const dinDLogTailBytes = 16 * 1024

// dinDLogTail returns the end of a container's last 40 log lines: at most dinDLogTailBytes, the newest kept, with a
// marker when earlier text was cut. The read has its own short context, so it works after a startup deadline.
func dinDLogTail(ctx context.Context, client DockerAPI, id string) (string, error) {
	ctx, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer done()
	stream, err := client.ContainerLogs(ctx, id, dockerclient.ContainerLogsOptions{ShowStdout: true, ShowStderr: true, Tail: "40"})
	if err != nil {
		return "", err
	}
	defer stream.Close()
	w := &tailLogWriter{keep: dinDLogTailBytes}
	_, err = stdcopy.StdCopy(w, w, &boundedDockerFrames{source: io.LimitReader(stream, 1024*1024)})
	if err != nil && w.buf.Len() == 0 {
		return "", err
	}
	text := w.buf.String()
	if w.cut {
		if i := strings.IndexByte(text, '\n'); i >= 0 && i < len(text)-1 {
			text = text[i+1:]
		}
		text = "[earlier log cut]\n" + text
	}
	return strings.TrimRight(text, "\n"), nil
}

// tailLogWriter keeps only the last keep bytes written to it.
type tailLogWriter struct {
	buf  bytes.Buffer
	keep int
	cut  bool
}

func (w *tailLogWriter) Write(p []byte) (int, error) {
	n := len(p)
	w.buf.Write(p)
	if over := w.buf.Len() - w.keep; over > 0 {
		w.buf.Next(over)
		w.cut = true
	}
	return n, nil
}

// withDinDLog adds a container's log tail to a startup error (the rollback removes the container and its log).
func withDinDLog(ctx context.Context, client DockerAPI, id string, cause error) error {
	tail, err := dinDLogTail(ctx, client, id)
	if err != nil {
		return fmt.Errorf("%w (log unavailable: %v)", cause, err)
	}
	return fmt.Errorf("%w; its last log lines:\n%s", cause, tail)
}

func waitDinDReady(ctx context.Context, client DockerAPI, id string) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := client.ContainerInspect(ctx, id, dockerclient.ContainerInspectOptions{})
		if err != nil && ctx.Err() != nil {
			return withDinDLog(ctx, client, id, fmt.Errorf("wait for DinD daemon readiness: %w", ctx.Err()))
		}
		if err != nil {
			return fmt.Errorf("inspect DinD daemon readiness: %w", err)
		}
		state := result.Container.State
		if state == nil || !state.Running {
			code := -1
			if state != nil {
				code = state.ExitCode
			}
			return withDinDLog(ctx, client, id, fmt.Errorf("DinD daemon exited before becoming ready (exit code %d)", code))
		}
		if state.Health != nil {
			switch state.Health.Status {
			case container.Healthy:
				return nil
			case container.Unhealthy:
				return withDinDLog(ctx, client, id, errors.New("DinD daemon became unhealthy before startup completed"))
			}
		}
		select {
		case <-ctx.Done():
			return withDinDLog(ctx, client, id, fmt.Errorf("wait for DinD daemon readiness: %w", ctx.Err()))
		case <-ticker.C:
		}
	}
}

func (p *DockerProvider) waitDinDInstance(ctx context.Context, id string) error {
	result, err := p.dockerClient.ContainerList(ctx, dockerclient.ContainerListOptions{All: true})
	if err != nil {
		return fmt.Errorf("find DinD instance: %w", err)
	}
	group, err := dinDGroupForRunner(ctx, p.dockerClient, id, result.Items)
	if err != nil {
		return err
	}
	if group == "" {
		return p.waitContainer(ctx, id)
	}
	var daemon string
	for _, c := range result.Items {
		if c.Labels[dindInstanceLabel] == group && ownedDinDResource(c.Labels, "daemon") {
			daemon = c.ID
			break
		}
	}
	if daemon == "" {
		return p.stopRunnerForDaemonFailure(ctx, id, errors.New("DinD daemon is missing"))
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type exit struct {
		daemon bool
		err    error
	}
	done := make(chan exit, 2)
	go func() { done <- exit{err: p.waitContainer(waitCtx, id)} }()
	go func() { done <- exit{daemon: true, err: p.waitContainer(waitCtx, daemon)} }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case result := <-done:
		if !result.daemon {
			return result.err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if result.err != nil {
			return fmt.Errorf("observe DinD daemon: %w", result.err)
		}
		return p.stopRunnerForDaemonFailure(ctx, id, errors.New("DinD daemon exited"))
	}
}

func (p *DockerProvider) stopRunnerForDaemonFailure(ctx context.Context, id string, cause error) error {
	timeout := 0
	_, err := p.dockerClient.ContainerStop(ctx, id, dockerclient.ContainerStopOptions{Timeout: &timeout})
	if err != nil && !cerrdefs.IsNotFound(err) && !cerrdefs.IsNotModified(err) {
		return errors.Join(cause, err)
	}
	p.logger.Warn("Runner stopped after private Docker daemon failure", slog.String("containerID", id), slog.Any("error", cause))
	// InstanceWatcher returns nil for confirmed termination. Returning the
	// daemon failure here would ask the controller to retry observation forever
	// when the daemon was removed, retaining the dead runner's capacity slot.
	return nil
}

// dinDFreshCgroupPrefix starts the entrypoint of a daemon with a capability list: Docker mounts a non-privileged
// container's /sys/fs/cgroup read-only, and a rootless daemon refuses writable-cgroups, but the dind entrypoint must
// create /sys/fs/cgroup/init. With SYS_ADMIN the container may mount a fresh cgroup2 over its own mount: the root of
// its cgroup namespace (pinned private), the view a privileged daemon gets. Then `exec "$@"` runs the image's own
// entrypoint (appended after this prefix) as PID 1 with the daemon's arguments (the Cmd); a failed unmount or mount
// starts no daemon (its log names the step).
var dinDFreshCgroupPrefix = []string{"sh", "-c",
	`umount /sys/fs/cgroup && mount -t cgroup2 cgroup2 /sys/fs/cgroup && exec "$@"`, "dind-cgroup"}

// dinDDaemonEntrypoint is the daemon container's entrypoint: nil (the image's own) for a privileged daemon; for one with
// a capability list the fresh-cgroup prefix and then the image's entrypoint, read from the image.
func (p *DockerProvider) dinDDaemonEntrypoint(ctx context.Context, privileged bool) ([]string, error) {
	if privileged {
		return nil, nil
	}
	image := p.dindConfig.EffectiveDinDImage()
	img, err := p.inspectDockerImageResult(ctx, image)
	if err != nil {
		return nil, fmt.Errorf("inspect DinD daemon image %s: %w", image, err)
	}
	var ep []string
	if img.Config != nil {
		ep = img.Config.Entrypoint
	}
	if len(ep) == 0 {
		return nil, fmt.Errorf("DinD daemon image %s has no entrypoint: a daemon with a capability list runs the image's entrypoint after its fresh cgroup2 mount", image)
	}
	return append(slices.Clone(dinDFreshCgroupPrefix), ep...), nil
}
