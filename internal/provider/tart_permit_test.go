package provider

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// The slot pool reads the permit; a Mac job's lease is released after its
// RemoveInstance returns, so the permit must be back by then.
func TestTartPermitIsBackWhenRemoveInstanceReturns(t *testing.T) {
	cmd := &mockCommandRunner{results: map[string]cmdResult{
		"tart clone": {}, "tart run": {}, "tart exec": {}, "tart stop": {}, "tart delete": {},
	}}
	b := newTestTartProvider(cmd)
	b.coordinator = NewTartHostCoordinator(1)
	var kicks atomic.Int32
	var freeAtKick atomic.Bool
	b.coordinator.OnPermitChange(func() {
		kicks.Add(1)
		freeAtKick.Store(b.coordinator.MacOSPermitFree())
	})
	if !b.coordinator.MacOSPermitFree() {
		t.Fatal("control: a fresh coordinator has a free permit")
	}
	id, err := b.StartInstance(context.Background(), "mac-job", "jit")
	if err != nil {
		t.Fatal(err)
	}
	if b.coordinator.MacOSPermitFree() {
		t.Fatal("a running macOS VM holds the only permit")
	}
	if kicks.Load() != 1 || freeAtKick.Load() {
		t.Fatalf("taking the permit must kick the pool once, with the permit already taken (kicks %d)", kicks.Load())
	}
	if err := b.RemoveInstance(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if !b.coordinator.MacOSPermitFree() {
		t.Fatal("RemoveInstance returned before the permit was back")
	}
	if kicks.Load() != 2 || !freeAtKick.Load() {
		t.Fatalf("permit return must kick the pool once more, with the permit already free (kicks %d)", kicks.Load())
	}
}

// MacOSPermitFree is the slot pool's "a macOS set can use a slot": no
// permit while both are held by running VMs; free again once they end.
func TestMacOSPermitFreeFollowsRunningVMs(t *testing.T) {
	p := newRunBlocksProvider()
	p.coordinator = NewTartHostCoordinator(2)
	if !p.coordinator.MacOSPermitFree() {
		t.Fatal("control: no VM, a permit is free")
	}
	var ids []string
	for _, name := range []string{"a", "b"} {
		id, err := p.StartInstance(context.Background(), name, "jit")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if p.coordinator.MacOSPermitFree() {
		t.Fatal("both permits held by running VMs: no macOS VM can start")
	}
	for _, id := range ids {
		_ = p.RemoveInstance(context.Background(), id)
	}
	if !p.coordinator.MacOSPermitFree() {
		t.Fatal("the permits are back")
	}
}

// A4b at the Tart level: two Mac jobs both hold a CI slot, but one macOS
// permit lets only one VM boot; the second boots when the first job ends,
// and every permit is back after both end. Control: two permits boot both
// at once.
func TestTheSecondMacJobBootsWhenTheFirstEnds(t *testing.T) {
	for _, permits := range []int{1, 2} {
		p := newRunBlocksProvider()
		p.coordinator = NewTartHostCoordinator(permits)
		first, err := p.StartInstance(context.Background(), "mac-1", "jit")
		if err != nil {
			t.Fatal(err)
		}
		second := make(chan string, 1)
		go func() {
			id, err := p.StartInstance(context.Background(), "mac-2", "jit")
			if err != nil {
				t.Error(err)
			}
			second <- id
		}()
		var secondID string
		if permits == 2 {
			select {
			case secondID = <-second:
			case <-time.After(5 * time.Second):
				t.Fatal("control: with two permits the second VM boots at once")
			}
		} else {
			select {
			case id := <-second:
				t.Fatalf("the second VM %s booted while the only permit was held", id)
			case <-time.After(200 * time.Millisecond):
			}
		}
		if err := p.RemoveInstance(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		if permits == 1 {
			select {
			case secondID = <-second:
			case <-time.After(5 * time.Second):
				t.Fatal("the second VM must boot when the first job ends")
			}
		}
		if err := p.RemoveInstance(context.Background(), secondID); err != nil {
			t.Fatal(err)
		}
		if got := len(p.coordinator.macOSPermits); got != permits {
			t.Fatalf("permits back after both jobs end: %d, want %d", got, permits)
		}
	}
}
