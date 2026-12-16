package provider

import (
	"context"
	"slices"
	"testing"
)

// B3 (the D81 docker plan): a drain removes only idle runners (controller: TestDrain_RemovesIdleKeepsBusy); this cell
// shows that removing the idle instance removes its whole group and leaves the busy instance's whole group (runner,
// daemon, data volume) running,
// and that the forced-stop path (controller: TestShutdown removes every instance) then removes the busy group too.
func TestDinDDrainKeepsTheBusyInstanceGroup(t *testing.T) {
	m := newDinDFake()
	p := newDinDTestProvider(m)
	idle, err := p.StartInstance(context.Background(), "job-idle", "jit-idle")
	if err != nil {
		t.Fatal(err)
	}
	busy, err := p.StartInstance(context.Background(), "job-busy", "jit-busy")
	if err != nil {
		t.Fatal(err)
	}
	group := m.objects[busy].Config.Labels["runscaler.dind-instance"]
	idleGroup := m.objects[idle].Config.Labels["runscaler.dind-instance"]
	if group == "" || idleGroup == "" || group == idleGroup {
		t.Fatalf("runner group labels: busy %q idle %q", group, idleGroup)
	}
	inGroup := func(group string, countStopped bool) (runner, daemon bool, stores int) { // gone means removed, not stopped
		m.mu.Lock()
		defer m.mu.Unlock()
		for id, o := range m.objects {
			if o.Config.Labels["runscaler.dind-instance"] != group || (m.stopped[id] && !countStopped) {
				continue
			}
			switch o.Config.Labels["runscaler.dind-role"] {
			case "runner":
				runner = true
			case "daemon":
				daemon = true
			}
		}
		for _, v := range m.stores {
			if v.Labels["runscaler.dind-instance"] == group {
				stores++
			}
		}
		return
	}
	volumes := func(group string) []string { // the group's volume names, every role (the owner index too)
		m.mu.Lock()
		defer m.mu.Unlock()
		var names []string
		for name, v := range m.stores {
			if v.Labels["runscaler.dind-instance"] == group {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		return names
	}
	busyVolumes := volumes(group)
	if err := p.RemoveInstance(context.Background(), idle); err != nil { // the drain: the idle runner goes
		t.Fatal(err)
	}
	if r, d, s := inGroup(idleGroup, true); r || d || s != 0 {
		t.Fatalf("the drain left the idle group: runner %v daemon %v stores %d", r, d, s)
	}
	if r, d, s := inGroup(group, false); !r || !d || s == 0 {
		t.Fatalf("the drain's removal of the idle runner touched the busy group: runner %v daemon %v stores %d", r, d, s)
	}
	if got := volumes(group); !slices.Equal(got, busyVolumes) {
		t.Fatalf("the drain changed the busy group's volumes: before %v, after %v", busyVolumes, got)
	}
	if err := p.RemoveInstance(context.Background(), busy); err != nil { // the forced stop: every instance goes
		t.Fatal(err)
	}
	if r, d, s := inGroup(group, true); r || d || s != 0 {
		t.Fatalf("the forced stop left the busy group: runner %v daemon %v stores %d", r, d, s)
	}
}
