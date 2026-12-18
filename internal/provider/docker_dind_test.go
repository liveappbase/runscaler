package provider

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	dockerspec "github.com/moby/docker-image-spec/specs-go/v1"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/volume"
	dockerclient "github.com/moby/moby/client"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/ysya/runscaler/internal/config"
)

// The fake models Docker's external resource state, including volume references
// and wait cancellation. Provider provisioning and cleanup remain real.
type dinDFake struct {
	*mockDocker
	mu         sync.Mutex
	objects    map[string]dockerclient.ContainerCreateOptions
	stores     map[string]volume.Volume
	stopped    map[string]bool
	exits      map[string]chan struct{}
	events     []string
	fail       string
	starting   bool
	initExit   int64
	initBlocks bool
	onCreate   func(dockerclient.ContainerCreateOptions)
	// noNewPrivs models a daemon with no-new-privileges: sudo cannot gain root.
	noNewPrivs bool
	images     map[string]bool
	pulls      []string
	// daemonExits makes the daemon exit (code 1) as soon as it starts; logs holds each role's log text.
	daemonExits bool
	unhealthy   bool
	logs        map[string]string
	logsFail    bool
	onInspect   func(role string)
	// entrypoints is each image's Config.Entrypoint for ImageInspect (absent: dockerd-entrypoint.sh, the dind image's);
	// noEntrypoint makes every image report none.
	entrypoints  map[string][]string
	noEntrypoint bool
	// inspectOpts counts, per image, the ImageInspect calls that passed an option (a platform).
	inspectOpts map[string]int
}

func (m *dinDFake) ImageInspect(ctx context.Context, image string, options ...dockerclient.ImageInspectOption) (dockerclient.ImageInspectResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(options) > 0 {
		if m.inspectOpts == nil {
			m.inspectOpts = map[string]int{}
		}
		m.inspectOpts[image]++
	}
	if m.images == nil {
		r, err := m.mockDocker.ImageInspect(ctx, image, options...)
		return m.withEntrypoint(image, r), err
	}
	if !m.images[image] {
		return dockerclient.ImageInspectResult{}, cerrdefs.ErrNotFound
	}
	return m.withEntrypoint(image, dockerclient.ImageInspectResult{}), ctx.Err()
}

func (m *dinDFake) withEntrypoint(image string, r dockerclient.ImageInspectResult) dockerclient.ImageInspectResult {
	ep, ok := m.entrypoints[image]
	if !ok {
		ep = []string{"dockerd-entrypoint.sh"}
	}
	if m.noEntrypoint {
		ep = nil
	}
	r.Config = &dockerspec.DockerOCIImageConfig{ImageConfig: ocispec.ImageConfig{Entrypoint: ep}}
	return r
}

func (m *dinDFake) ImagePull(ctx context.Context, image string, options dockerclient.ImagePullOptions) (dockerclient.ImagePullResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.images == nil {
		return m.mockDocker.ImagePull(ctx, image, options)
	}
	m.pulls = append(m.pulls, image)
	m.images[image] = true
	return mockImagePullResponse{Reader: strings.NewReader("{}")}, ctx.Err()
}

func TestDinDRepairsPrunedDaemonImageAcrossScaleSets(t *testing.T) {
	m := newDinDFake()
	m.images = map[string]bool{"runner:test": true}
	p1, p2 := newDinDTestProvider(m), newDinDTestProvider(m)
	shared := NewDockerImagePullCoordinator()
	p1.imageCoordinator, p2.imageCoordinator = shared, shared
	var wg sync.WaitGroup
	for i, p := range []*DockerProvider{p1, p2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.StartInstance(context.Background(), fmt.Sprintf("repair-%d", i), ""); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if !slices.Equal(m.pulls, []string{"docker:29-dind"}) {
		t.Fatalf("daemon image recovery was missing or duplicated: %v", m.pulls)
	}
	groups, err := FindDinDOrphans(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range groups {
		if err := RemoveDinDInstance(context.Background(), m, group, slog.Default()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDinDPreservesNativeActionsCacheGuard(t *testing.T) {
	m := newDinDFake()
	p := NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{DaemonMode: "dind", ActionsCacheURL: "http://cache.example.test"}}, m, slog.New(slog.DiscardHandler))
	id, err := p.StartInstance(context.Background(), "native-cache", "")
	if err != nil {
		t.Fatal(err)
	}
	runner := m.objects[id]
	if !strings.Contains(strings.Join(runner.Config.Cmd, " "), "/usr/local/bin/runner-local-cache-check &&") {
		t.Fatal("DinD bypassed native Actions cache guard")
	}
	if !slices.Contains(runner.Config.Env, "CUSTOM_ACTIONS_RESULTS_URL=http://cache.example.test") {
		t.Fatal("DinD discarded native cache endpoint")
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

func newDinDFake() *dinDFake {
	return &dinDFake{mockDocker: &mockDocker{imagePresent: true}, objects: map[string]dockerclient.ContainerCreateOptions{}, stores: map[string]volume.Volume{}, stopped: map[string]bool{}, exits: map[string]chan struct{}{}}
}

func (m *dinDFake) ContainerCreate(ctx context.Context, o dockerclient.ContainerCreateOptions) (dockerclient.ContainerCreateResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	role := o.Config.Labels["runscaler.dind-role"]
	m.events = append(m.events, "create:"+role)
	if m.onCreate != nil {
		m.onCreate(o)
	}
	if m.fail == "create:"+role {
		return dockerclient.ContainerCreateResult{}, errors.New("injected create failure")
	}
	if err := ctx.Err(); err != nil {
		return dockerclient.ContainerCreateResult{}, err
	}
	id := "id-" + o.Name
	m.objects[id] = o
	m.exits[id] = make(chan struct{})
	return dockerclient.ContainerCreateResult{ID: id}, nil
}

func (m *dinDFake) ContainerStart(ctx context.Context, id string, _ dockerclient.ContainerStartOptions) (dockerclient.ContainerStartResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	role := m.objects[id].Config.Labels["runscaler.dind-role"]
	m.events = append(m.events, "start:"+role)
	if m.fail == "start:"+role {
		return dockerclient.ContainerStartResult{}, errors.New("injected start failure")
	}
	if m.daemonExits && role == "daemon" {
		m.stopped[id] = true
	}
	return dockerclient.ContainerStartResult{}, ctx.Err()
}

func (m *dinDFake) ContainerInspect(ctx context.Context, id string, _ dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objects[id]
	if !ok {
		return dockerclient.ContainerInspectResult{}, cerrdefs.ErrNotFound
	}
	role := o.Config.Labels["runscaler.dind-role"]
	m.events = append(m.events, "inspect:"+role)
	if m.onInspect != nil {
		m.onInspect(role)
	}
	if m.fail == "inspect:"+role {
		return dockerclient.ContainerInspectResult{}, errors.New("injected inspect failure")
	}
	health := container.Healthy
	if m.starting {
		health = container.Starting
	}
	if m.unhealthy {
		health = container.Unhealthy
	}
	state := &container.State{Running: !m.stopped[id], Health: &container.Health{Status: health}}
	if m.daemonExits && role == "daemon" && m.stopped[id] {
		state.Status, state.ExitCode = container.StateExited, 1
	}
	return dockerclient.ContainerInspectResult{Container: container.InspectResponse{ID: id, Config: o.Config, State: state}}, ctx.Err()
}

func (m *dinDFake) ContainerStop(ctx context.Context, id string, _ dockerclient.ContainerStopOptions) (dockerclient.ContainerStopResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objects[id]
	if !ok {
		return dockerclient.ContainerStopResult{}, cerrdefs.ErrNotFound
	}
	m.events = append(m.events, "stop:"+o.Config.Labels["runscaler.dind-role"])
	if !m.stopped[id] {
		m.stopped[id] = true
		close(m.exits[id])
	}
	return dockerclient.ContainerStopResult{}, ctx.Err()
}

func (m *dinDFake) ContainerRemove(ctx context.Context, id string, _ dockerclient.ContainerRemoveOptions) (dockerclient.ContainerRemoveResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objects[id]
	if !ok {
		return dockerclient.ContainerRemoveResult{}, cerrdefs.ErrNotFound
	}
	role := o.Config.Labels["runscaler.dind-role"]
	m.events = append(m.events, "remove:"+role)
	if m.fail == "remove:"+role {
		return dockerclient.ContainerRemoveResult{}, errors.New("injected removal failure")
	}
	if !m.stopped[id] {
		m.stopped[id] = true
		close(m.exits[id])
	}
	delete(m.objects, id)
	return dockerclient.ContainerRemoveResult{}, ctx.Err()
}

func (m *dinDFake) ContainerList(ctx context.Context, _ dockerclient.ContainerListOptions) (dockerclient.ContainerListResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var result dockerclient.ContainerListResult
	for id, o := range m.objects {
		c := container.Summary{ID: id, Names: []string{"/" + o.Name}, Labels: o.Config.Labels}
		c.HostConfig.NetworkMode = string(o.HostConfig.NetworkMode)
		for _, v := range o.HostConfig.Mounts {
			c.Mounts = append(c.Mounts, container.MountPoint{Type: v.Type, Name: v.Source, Destination: v.Target})
		}
		result.Items = append(result.Items, c)
	}
	return result, ctx.Err()
}

func (m *dinDFake) VolumeCreate(ctx context.Context, o dockerclient.VolumeCreateOptions) (dockerclient.VolumeCreateResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail == "volume" {
		return dockerclient.VolumeCreateResult{}, errors.New("injected volume failure")
	}
	v := volume.Volume{Name: o.Name, Labels: o.Labels}
	m.stores[o.Name] = v
	return dockerclient.VolumeCreateResult{Volume: v}, ctx.Err()
}

func (m *dinDFake) VolumeList(ctx context.Context, _ dockerclient.VolumeListOptions) (dockerclient.VolumeListResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var r dockerclient.VolumeListResult
	for _, v := range m.stores {
		r.Items = append(r.Items, v)
	}
	return r, ctx.Err()
}

func (m *dinDFake) VolumeRemove(ctx context.Context, name string, o dockerclient.VolumeRemoveOptions) (dockerclient.VolumeRemoveResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if o.Force {
		return dockerclient.VolumeRemoveResult{}, errors.New("must not force volume removal")
	}
	if m.fail == "volume-remove" {
		return dockerclient.VolumeRemoveResult{}, errors.New("injected volume removal failure")
	}
	for _, c := range m.objects {
		for _, v := range c.HostConfig.Mounts {
			if v.Source == name {
				return dockerclient.VolumeRemoveResult{}, errors.New("volume still in use")
			}
		}
	}
	delete(m.stores, name)
	return dockerclient.VolumeRemoveResult{}, ctx.Err()
}

func (m *dinDFake) ContainerWait(ctx context.Context, id string, _ dockerclient.ContainerWaitOptions) dockerclient.ContainerWaitResult {
	r := make(chan container.WaitResponse, 1)
	e := make(chan error, 1)
	m.mu.Lock()
	o, ok := m.objects[id]
	exit := m.exits[id]
	status := m.initExit
	if m.noNewPrivs && ok && strings.Contains(strings.Join(o.Config.Cmd, " "), "sudo") {
		status = 1
	}
	failure := m.fail
	m.mu.Unlock()
	if !ok {
		e <- cerrdefs.ErrNotFound
	} else if failure == "wait:daemon" && o.Config.Labels[dindRoleLabel] == "daemon" {
		e <- errors.New("injected monitor failure")
	} else if o.Config.Labels["runscaler.dind-role"] == "init" && !m.initBlocks {
		r <- container.WaitResponse{StatusCode: status}
	} else {
		go func() {
			select {
			case <-exit:
				r <- container.WaitResponse{}
			case <-ctx.Done():
				e <- ctx.Err()
			}
		}()
	}
	return dockerclient.ContainerWaitResult{Result: r, Error: e}
}

func (m *dinDFake) ContainerLogs(ctx context.Context, id string, _ dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.logsFail {
		return nil, errors.New("injected logs failure")
	}
	o, ok := m.objects[id]
	if !ok {
		return nil, cerrdefs.ErrNotFound
	}
	return dinDFakeLogStream(m.logs[o.Config.Labels[dindRoleLabel]]), nil
}

func newDinDTestProvider(m *dinDFake) *DockerProvider {
	return NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{DaemonMode: "dind", SharedVolume: "/shared", SharedVolumeName: "persistent-shared", CacheVolumes: []string{"persistent-cache:/home/runner/.cache"}}}, m, slog.New(slog.DiscardHandler))
}

func TestDinDInstancesHavePrivateDaemonsAndStorage(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	var ids []string
	for _, name := range []string{"job-a", "job-b"} {
		id, err := p.StartInstance(context.Background(), name, "private-jit")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	groups := map[string]bool{}
	data := map[string]bool{}
	for id, o := range m.objects {
		role := o.Config.Labels["runscaler.dind-role"]
		group := o.Config.Labels["runscaler.dind-instance"]
		groups[group] = true
		for _, v := range o.HostConfig.Mounts {
			if v.Type == mount.TypeBind {
				t.Fatalf("outer bind leaked into %s: %+v", role, v)
			}
			if v.Target == "/var/lib/docker" {
				data[v.Source] = true
			}
		}
		switch role {
		case "runner":
			if o.HostConfig.Privileged {
				t.Fatal("runner must remain unprivileged")
			}
			if o.HostConfig.CgroupnsMode != "private" {
				t.Fatal("runner must not expose host cgroup paths to GitHub container compatibility checks")
			}
			if !strings.HasPrefix(string(o.HostConfig.NetworkMode), "container:") {
				t.Fatal("runner does not share its daemon network")
			}
			if !slices.Contains(o.Config.Env, "DOCKER_HOST=unix:///var/run/docker.sock") {
				t.Fatal("missing private socket environment")
			}
			if !slices.Contains(o.Config.Env, "ACTIONS_RUNNER_INPUT_JITCONFIG=private-jit") {
				t.Fatal("missing runner JIT")
			}
		case "daemon":
			if !o.HostConfig.Privileged {
				t.Fatal("daemon is not privileged")
			}
			if !slices.Equal([]string(o.Config.Cmd), []string{"dockerd", "--host=unix:///var/run/docker.sock", "--group=123"}) {
				t.Fatalf("unexpected daemon listeners: %v", o.Config.Cmd)
			}
			if strings.Contains(strings.Join(o.Config.Env, " "), "private-jit") {
				t.Fatal("JIT leaked to daemon")
			}
		default:
			t.Fatalf("initializer survived successful start: %s %s", id, role)
		}
	}
	if len(groups) != 2 || len(data) != 2 {
		t.Fatalf("instances share state: groups=%v data=%v", groups, data)
	}
	ready := slices.Index(m.events, "inspect:daemon")
	runner := slices.Index(m.events, "create:runner")
	if ready < 0 || runner < ready {
		t.Fatalf("runner started before daemon readiness: %v", m.events)
	}
	for _, id := range ids {
		if err := p.RemoveInstance(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("leaked resources: %v %v", m.objects, m.stores)
	}
}

func TestDinDStartupRollsBackEveryFailure(t *testing.T) {
	for _, failure := range []string{"volume", "create:init", "start:init", "init-exit", "create:daemon", "start:daemon", "inspect:daemon", "create:runner", "start:runner", "timeout"} {
		t.Run(failure, func(t *testing.T) {
			m := newDinDFake()
			m.fail = failure
			if failure == "init-exit" {
				m.initExit = 1
			}
			p := newDinDTestProvider(m)
			ctx := context.Background()
			if failure == "timeout" {
				m.starting = true
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 15*time.Millisecond)
				defer cancel()
			}
			if _, err := p.StartInstance(ctx, "failure-test", "private-jit"); err == nil {
				t.Fatal("startup unexpectedly succeeded")
			}
			if len(m.objects) != 0 || len(m.stores) != 0 {
				t.Fatalf("rollback leaked resources: %d containers, %d volumes", len(m.objects), len(m.stores))
			}
		})
	}
}

func TestDinDCleanupRecoversAfterRunnerDisappears(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	id, err := p.StartInstance(context.Background(), "lost-runner", "")
	if err != nil {
		t.Fatal(err)
	}
	delete(m.objects, id)
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("resources stranded after runner removal: %v %v", m.objects, m.stores)
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

func TestDinDOrphansIncludeVolumeOnlyAndPreserveUnrelatedResources(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	id, err := p.StartInstance(context.Background(), "orphan", "")
	if err != nil {
		t.Fatal(err)
	}
	group := m.objects[id].Config.Labels["runscaler.dind-instance"]
	for id := range m.objects {
		delete(m.objects, id)
	}
	m.stores["persistent-cache"] = volume.Volume{Name: "persistent-cache"}
	m.stores["foreign"] = volume.Volume{Name: "foreign", Labels: map[string]string{"runscaler.dind-instance": group}}
	groups, err := FindDinDOrphans(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(groups, []string{group}) {
		t.Fatalf("volume-only group not discovered: %v", groups)
	}
	if err := RemoveDinDInstance(context.Background(), m, group, slog.Default()); err != nil {
		t.Fatal(err)
	}
	if len(m.stores) != 2 {
		t.Fatalf("unrelated volumes deleted or owned volumes leaked: %v", m.stores)
	}
}

func TestDinDRemovalFailureRetainsOwnershipForRetry(t *testing.T) {
	for _, failure := range []string{"remove:daemon", "volume-remove"} {
		t.Run(failure, func(t *testing.T) {
			m := newDinDFake()
			p := newDinDTestProvider(m)
			id, err := p.StartInstance(context.Background(), "retry", "")
			if err != nil {
				t.Fatal(err)
			}
			m.fail = failure
			if err := p.RemoveInstance(context.Background(), id); err == nil {
				t.Fatal("cleanup failure hidden")
			}
			m.fail = ""
			if err := p.RemoveInstance(context.Background(), id); err != nil {
				t.Fatal(err)
			}
			if len(m.objects) != 0 || len(m.stores) != 0 {
				t.Fatal("retry left resources")
			}
		})
	}
}

func TestDinDDaemonExitStopsRunner(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	id, err := p.StartInstance(context.Background(), "daemon-exit", "")
	if err != nil {
		t.Fatal(err)
	}
	var daemon string
	for id, o := range m.objects {
		if o.Config.Labels["runscaler.dind-role"] == "daemon" {
			daemon = id
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.WaitInstance(ctx, id) }()
	if _, err := m.ContainerStop(ctx, daemon, dockerclient.ContainerStopOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("terminated runner must be reported as stopped so controller releases capacity: %v", err)
	}
	m.mu.Lock()
	stopped := m.stopped[id]
	m.mu.Unlock()
	if !stopped {
		t.Fatal("runner survived daemon exit")
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

func TestDinDMissingDaemonCompletesRepeatedObservation(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	id, err := p.StartInstance(context.Background(), "daemon-removed", "")
	if err != nil {
		t.Fatal(err)
	}
	for daemonID, o := range m.objects {
		if o.Config.Labels[dindRoleLabel] == "daemon" {
			delete(m.objects, daemonID)
		}
	}
	for range 2 {
		if err := p.WaitInstance(context.Background(), id); err != nil {
			t.Fatalf("missing daemon prevents controller eviction: %v", err)
		}
	}
	if !m.stopped[id] {
		t.Fatal("runner survived missing daemon")
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

func TestDinDObservationFailureDoesNotStopRunner(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	id, err := p.StartInstance(context.Background(), "monitor-retry", "")
	if err != nil {
		t.Fatal(err)
	}
	m.fail = "wait:daemon"
	if err := p.WaitInstance(context.Background(), id); err == nil {
		t.Fatal("monitor failure must request a retry")
	}
	m.mu.Lock()
	stopped := m.stopped[id]
	m.mu.Unlock()
	if stopped {
		t.Fatal("transient observation failure stopped a healthy runner")
	}
	m.mu.Lock()
	m.fail = ""
	m.mu.Unlock()
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

func TestDinDConcurrentStartsDoNotShareState(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.StartInstance(context.Background(), fmt.Sprintf("parallel-%d", i), ""); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	groups, err := FindDinDOrphans(context.Background(), m)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 4 {
		t.Fatalf("concurrent groups=%v", groups)
	}
	for _, g := range groups {
		if err := RemoveDinDInstance(context.Background(), m, g, slog.Default()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDinDSidecarDoesNotSeedPersistentCachesFromDaemonImage(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	if _, err := p.StartInstance(context.Background(), "cache-copy", ""); err != nil {
		t.Fatal(err)
	}
	for _, o := range m.objects {
		if o.Config.Labels[dindRoleLabel] != "daemon" {
			continue
		}
		for _, v := range o.HostConfig.Mounts {
			if v.Source == "persistent-shared" || v.Source == "persistent-cache" {
				if v.VolumeOptions == nil || !v.VolumeOptions.NoCopy {
					t.Fatalf("daemon image may populate runner cache %s", v.Source)
				}
			}
		}
	}
}

func TestDinDCanceledRemovalPreservesResources(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	id, err := p.StartInstance(context.Background(), "canceled-remove", "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.RemoveInstance(ctx, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cleanup = %v", err)
	}
	if len(m.objects) != 2 || len(m.stores) != 5 {
		t.Fatal("canceled cleanup modified resources")
	}
	if err := p.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
}

// Moby's wait API sends decoded results on an unbuffered channel. Cancellation
// must consume either that result or its context error rather than strand the
// SDK's response goroutine when a result races with cancellation.
type unbufferedWaitDocker struct {
	*mockDocker
	ready   chan struct{}
	sent    chan struct{}
	release chan struct{}
}

func (m *unbufferedWaitDocker) ContainerWait(ctx context.Context, _ string, _ dockerclient.ContainerWaitOptions) dockerclient.ContainerWaitResult {
	result := make(chan container.WaitResponse)
	err := make(chan error, 1)
	close(m.ready)
	go func() {
		<-ctx.Done()
		select {
		case result <- container.WaitResponse{}:
			close(m.sent)
		case <-m.release:
		}
	}()
	return dockerclient.ContainerWaitResult{Result: result, Error: err}
}

func TestDockerWaitCancellationConsumesDecodedResult(t *testing.T) {
	for _, initializer := range []bool{false, true} {
		t.Run(fmt.Sprintf("initializer=%v", initializer), func(t *testing.T) {
			m := &unbufferedWaitDocker{mockDocker: &mockDocker{imagePresent: true}, ready: make(chan struct{}), sent: make(chan struct{}), release: make(chan struct{})}
			t.Cleanup(func() { close(m.release) })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			p, _ := newTestDockerProvider("", false)
			p.dockerClient = m
			go func() {
				if initializer {
					done <- waitDinDInitializer(ctx, m, "runner")
				} else {
					done <- p.waitContainer(ctx, "runner")
				}
			}()
			<-m.ready
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation result = %v", err)
			}
			select {
			case <-m.sent:
			case <-time.After(100 * time.Millisecond):
				t.Fatal("decoded SDK wait result was abandoned on cancellation")
			}
		})
	}
}

func dinDObject(t *testing.T, m *dinDFake, role string) dockerclient.ContainerCreateOptions {
	t.Helper()
	for _, o := range m.objects {
		if o.Config.Labels[dindRoleLabel] == role {
			return o
		}
	}
	t.Fatalf("no %s container", role)
	return dockerclient.ContainerCreateOptions{}
}

func TestDinDInitNeedsNoSudo(t *testing.T) {
	m := newDinDFake()
	m.noNewPrivs = true
	var initCfg *container.Config
	m.onCreate = func(o dockerclient.ContainerCreateOptions) {
		if o.Config.Labels[dindRoleLabel] == "init" {
			initCfg = o.Config
		}
	}
	p := newDinDTestProvider(m)
	if _, err := p.StartInstance(context.Background(), "nnp", ""); err != nil {
		t.Fatalf("start under no-new-privileges: %v", err)
	}
	if initCfg == nil || initCfg.User != "0" || strings.Contains(strings.Join(initCfg.Cmd, " "), "sudo") {
		t.Fatalf("init must run as uid 0 without sudo: %+v", initCfg)
	}
}

func TestDinDNoSudoFakeRefusesSudo(t *testing.T) {
	m := newDinDFake()
	m.noNewPrivs = true
	m.objects["id-x"] = dockerclient.ContainerCreateOptions{Config: &container.Config{Cmd: []string{"sudo chown x"}, Labels: map[string]string{dindRoleLabel: "init"}}}
	r := m.ContainerWait(context.Background(), "id-x", dockerclient.ContainerWaitOptions{})
	if got := <-r.Result; got.StatusCode == 0 {
		t.Fatal("control: the fake must fail an init that calls sudo")
	}
}

func TestDinDDaemonNoNewPrivileges(t *testing.T) {
	for _, on := range []bool{true, false} {
		m := newDinDFake()
		p := NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{DaemonMode: "dind", DinDNoNewPrivileges: on}}, m, slog.New(slog.DiscardHandler))
		if _, err := p.StartInstance(context.Background(), "nnp", ""); err != nil {
			t.Fatal(err)
		}
		d := dinDObject(t, m, "daemon")
		if got := slices.Contains(d.HostConfig.SecurityOpt, "no-new-privileges=true"); got != on {
			t.Fatalf("key %v: daemon SecurityOpt %v", on, d.HostConfig.SecurityOpt)
		}
	}
}

func TestDinDDaemonCapabilitiesReplacePrivileged(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "seccomp.json")
	if err := os.WriteFile(profile, []byte(`{"defaultAction":"SCMP_ACT_ERRNO"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	m := newDinDFake()
	p := NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{
		DaemonMode: "dind", DinDCapabilities: []string{"SYS_ADMIN", "cap_net_admin"}, DinDSeccompProfile: profile, DinDNoNewPrivileges: true,
	}}, m, slog.New(slog.DiscardHandler))
	if _, err := p.StartInstance(context.Background(), "narrow", ""); err != nil {
		t.Fatal(err)
	}
	h := dinDObject(t, m, "daemon").HostConfig
	if h.Privileged {
		t.Fatal("daemon still privileged with a capability list")
	}
	if !slices.Equal(h.CapDrop, []string{"ALL"}) || !slices.Equal(h.CapAdd, []string{"SYS_ADMIN", "NET_ADMIN"}) {
		t.Fatalf("capabilities not exact: add=%v drop=%v", h.CapAdd, h.CapDrop)
	}
	if !slices.Contains(h.SecurityOpt, `seccomp={"defaultAction":"SCMP_ACT_ERRNO"}`) || !slices.Contains(h.SecurityOpt, "no-new-privileges=true") {
		t.Fatalf("SecurityOpt %v", h.SecurityOpt)
	}
	if h.MaskedPaths == nil || len(h.MaskedPaths) != 0 || h.ReadonlyPaths == nil || len(h.ReadonlyPaths) != 0 {
		t.Fatalf("proc paths must be unmasked: masked=%#v ro=%#v", h.MaskedPaths, h.ReadonlyPaths)
	}

	m = newDinDFake()
	p = newDinDTestProvider(m)
	if _, err := p.StartInstance(context.Background(), "today", ""); err != nil {
		t.Fatal(err)
	}
	h = dinDObject(t, m, "daemon").HostConfig
	if !h.Privileged || len(h.CapAdd) != 0 || h.MaskedPaths != nil || len(h.SecurityOpt) != 0 {
		t.Fatalf("control: without the keys the daemon must stay as today: %+v", h)
	}
}

func TestDinDMissingSeccompProfileFailsStart(t *testing.T) {
	m := newDinDFake()
	p := NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{
		DaemonMode: "dind", DinDCapabilities: []string{"SYS_ADMIN"}, DinDSeccompProfile: filepath.Join(t.TempDir(), "absent.json"),
	}}, m, slog.New(slog.DiscardHandler))
	if _, err := p.StartInstance(context.Background(), "noprofile", ""); err == nil {
		t.Fatal("a missing seccomp profile must fail the start, never fall back to privileged")
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("rollback leaked: %v %v", m.objects, m.stores)
	}
}

// A daemon with a capability list cannot write the cgroup mount Docker gives a non-privileged container (read-only), and
// a rootless daemon refuses writable-cgroups; the dind entrypoint needs it writable (its /sys/fs/cgroup/init). So the
// narrow daemon mounts a fresh cgroup2 over its own (the root of its cgroup namespace, pinned private), then runs the
// image's own entrypoint as PID 1 with the same arguments. The privileged daemon keeps the image's entrypoint; both
// daemons get a private cgroup namespace, whatever the host daemon's default.
func TestDinDNarrowDaemonMountsItsOwnCgroup(t *testing.T) {
	m := newDinDFake()
	p := NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{
		DaemonMode: "dind", DinDCapabilities: []string{"SYS_ADMIN"},
	}}, m, slog.New(slog.DiscardHandler))
	if _, err := p.StartInstance(context.Background(), "narrow", ""); err != nil {
		t.Fatal(err)
	}
	d := dinDObject(t, m, "daemon")
	want := []string{"sh", "-c", `umount /sys/fs/cgroup && mount -t cgroup2 cgroup2 /sys/fs/cgroup && exec "$@"`, "dind-cgroup", "dockerd-entrypoint.sh"}
	if !slices.Equal([]string(d.Config.Entrypoint), want) {
		t.Fatalf("narrow daemon entrypoint %q, want %q", d.Config.Entrypoint, want)
	}
	if !slices.Equal([]string(d.Config.Cmd), []string{"dockerd", "--host=unix:///var/run/docker.sock", "--group=123"}) {
		t.Fatalf("narrow daemon arguments changed: %v", d.Config.Cmd)
	}
	if d.HostConfig.CgroupnsMode != "private" {
		t.Fatalf("narrow daemon cgroup namespace %q, want private", d.HostConfig.CgroupnsMode)
	}

	m = newDinDFake()
	if _, err := newDinDTestProvider(m).StartInstance(context.Background(), "today", ""); err != nil {
		t.Fatal(err)
	}
	d = dinDObject(t, m, "daemon")
	if d.Config.Entrypoint != nil {
		t.Fatalf("control: the privileged daemon must keep the image's entrypoint, got %q", d.Config.Entrypoint)
	}
	if d.HostConfig.CgroupnsMode != "private" {
		t.Fatalf("privileged daemon cgroup namespace %q, want private", d.HostConfig.CgroupnsMode)
	}
}

// The wrapper runs the CONFIGURED image's entrypoint (a custom dind image may have its own), and an image with none
// fails the start with nothing left behind.
func TestDinDNarrowDaemonRunsTheImageEntrypoint(t *testing.T) {
	m := newDinDFake()
	m.entrypoints = map[string][]string{"custom:dind": {"/my-entry.sh", "--x"}}
	p := NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{
		DaemonMode: "dind", DinDImage: "custom:dind", DinDCapabilities: []string{"SYS_ADMIN"},
	}}, m, slog.New(slog.DiscardHandler))
	if _, err := p.StartInstance(context.Background(), "custom", ""); err != nil {
		t.Fatal(err)
	}
	e := dinDObject(t, m, "daemon").Config.Entrypoint
	if len(e) != 6 || !slices.Equal([]string(e[4:]), []string{"/my-entry.sh", "--x"}) {
		t.Fatalf("custom image entrypoint not run: %q", e)
	}

	m = newDinDFake()
	m.noEntrypoint = true
	p = NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{
		DaemonMode: "dind", DinDCapabilities: []string{"SYS_ADMIN"},
	}}, m, slog.New(slog.DiscardHandler))
	_, err := p.StartInstance(context.Background(), "noentry", "")
	if err == nil || !strings.Contains(err.Error(), "no entrypoint") {
		t.Fatalf("an image with no entrypoint must fail the start, got %v", err)
	}
	if len(m.objects) != 0 || len(m.stores) != 0 {
		t.Fatalf("rollback leaked: %v %v", m.objects, m.stores)
	}
}

// The entrypoint read of a narrow daemon passes the set's platform, as the image ensure does (without it a
// cross-platform set finds no image).
func TestDinDNarrowEntrypointReadUsesThePlatform(t *testing.T) {
	m := newDinDFake()
	p := NewDockerProvider(config.ScaleSetConfig{RunnerImage: "runner:test", Docker: config.DockerConfig{
		DaemonMode: "dind", DinDCapabilities: []string{"SYS_ADMIN"},
	}}, m, slog.New(slog.DiscardHandler))
	p.platform = &ocispec.Platform{OS: "linux", Architecture: "amd64"}
	img := p.dindConfig.EffectiveDinDImage()
	if _, err := p.dinDDaemonEntrypoint(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if m.inspectOpts[img] != 1 {
		t.Fatalf("the entrypoint read of %s passed no platform (inspects with options: %d)", img, m.inspectOpts[img])
	}
}

// The wrapper's shell text, run by a real sh over stub umount, mount and an image entrypoint: the order, the
// arguments passed on whole, the entrypoint replacing the shell (exec: the same pid, so it is PID 1 in the
// container), and no entrypoint run when the unmount or the mount fails.
func TestDinDFreshCgroupWrapperRuns(t *testing.T) {
	// The shell: the first whose control (the same text without exec) runs the entrypoint as ANOTHER pid. dash, ash and
	// bash 5 run the last command of `a && b` without a fork even with no exec, so there the exec cannot be measured.
	var sh string
	measured := false
	for _, c := range []string{"/bin/bash", "bash", "sh"} {
		path, err := exec.LookPath(c)
		if err != nil {
			continue
		}
		if sh == "" {
			sh = path
		}
		noExec := slices.Clone(dinDFreshCgroupPrefix)
		noExec[2] = strings.Replace(noExec[2], `exec "$@"`, `"$@"`, 1)
		if _, pid, wpid, err := runFreshCgroupWrapper(t, path, noExec, ""); err == nil && pid != wpid {
			sh, measured = path, true
			break
		}
	}
	if sh == "" {
		t.Skip("no sh")
	}
	if !measured {
		t.Logf("no shell here forks for the last command without exec: the exec (PID 1) cannot be measured; order and arguments still are")
	}
	for _, fail := range []string{"", "umount", "mount"} {
		got, pid, wpid, runErr := runFreshCgroupWrapper(t, sh, dinDFreshCgroupPrefix, fail)
		want := "umount [/sys/fs/cgroup]\nmount [-t] [cgroup2] [cgroup2] [/sys/fs/cgroup]\nmy-entry.sh [dockerd] [--host=unix:///var/run/docker.sock] [--group=a b]\n"
		switch fail {
		case "umount":
			want = "umount [/sys/fs/cgroup]\n"
		case "mount":
			want = "umount [/sys/fs/cgroup]\nmount [-t] [cgroup2] [cgroup2] [/sys/fs/cgroup]\n"
		}
		if got != want {
			t.Fatalf("%s fail=%q: calls\n%s\nwant\n%s", sh, fail, got, want)
		}
		if (fail == "") != (runErr == nil) {
			t.Fatalf("%s fail=%q: exit %v", sh, fail, runErr)
		}
		if fail == "" && measured && pid != wpid {
			t.Fatalf("%s: the entrypoint ran as pid %s, not the wrapper's %s: no exec", sh, pid, wpid)
		}
	}
}

// runFreshCgroupWrapper runs PREFIX's shell text with SH over stub umount, mount and my-entry.sh (FAIL names the stub
// that exits 3): the calls in order, the entrypoint's pid, the wrapper's pid, and the exit.
func runFreshCgroupWrapper(t *testing.T, sh string, prefix []string, fail string) (calls, pid, wrapperPid string, runErr error) {
	t.Helper()
	dir := t.TempDir()
	log, pidf := filepath.Join(dir, "log"), filepath.Join(dir, "pid")
	for _, name := range []string{"umount", "mount", "my-entry.sh"} {
		body := "#!/bin/sh\nprintf '%s' \"" + name + "\" >> " + log + "\nfor a in \"$@\"; do printf ' [%s]' \"$a\" >> " + log + "; done\necho >> " + log + "\n"
		if name == "my-entry.sh" {
			body = "#!/bin/sh\necho $$ > " + pidf + "\n" + body[len("#!/bin/sh\n"):] // its pid first
		}
		if name == fail {
			body += "exit 3\n"
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	args := append(append([]string{}, prefix[1:]...), "my-entry.sh", "dockerd", "--host=unix:///var/run/docker.sock", "--group=a b")
	cmd := exec.Command(sh, args...)
	cmd.Env = []string{"PATH=" + dir + ":/usr/bin:/bin"}
	runErr = cmd.Run()
	got, _ := os.ReadFile(log)
	p, _ := os.ReadFile(pidf)
	return string(got), strings.TrimSpace(string(p)), fmt.Sprint(cmd.Process.Pid), runErr
}
