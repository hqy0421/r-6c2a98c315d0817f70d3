package identity

import (
	"errors"
	"testing"
	"time"
)

func testInstance(node string, cgroup, generation uint64, start time.Time, pod, controller string) Instance {
	return Instance{
		Key:  InstanceKey{Node: node, CgroupID: cgroup, Generation: generation},
		Name: "worker", StartedAt: start,
		Workload: WorkloadRef{Namespace: "prod", PodUID: pod, PodName: "pod", ControllerUID: controller, ControllerName: "deploy", ContainerName: "app"},
		Source:   "test",
	}
}

func TestRegistrySeparatesReusedCgroupGenerations(t *testing.T) {
	registry := NewRegistry()
	start := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	first := testInstance("node-a", 77, 1, start, "pod-old", "ctl-old")
	registered, _, err := registry.Register(first)
	if err != nil {
		t.Fatal(err)
	}
	finished := start.Add(30 * time.Second)
	if _, err := registry.Finish(registered.Key, finished); err != nil {
		t.Fatal(err)
	}
	second := testInstance("node-a", 77, 2, finished, "pod-new", "ctl-new")
	if _, _, err := registry.Register(second); err != nil {
		t.Fatal(err)
	}
	old := registry.Resolve("node-a", 77, start.Add(5*time.Second))
	if old.State != Resolved || old.Instance.Key.Generation != 1 {
		t.Fatalf("old sample resolved as %#v", old)
	}
	current := registry.Resolve("node-a", 77, finished.Add(time.Second))
	if current.State != Resolved || current.Instance.Key.Generation != 2 {
		t.Fatalf("new sample resolved as %#v", current)
	}
}

func TestRegistryRejectsOverlappingLifetimeAndStaleRebind(t *testing.T) {
	registry := NewRegistry()
	start := time.Now().UTC().Add(-time.Hour)
	in := testInstance("node-a", 90, 1, start, "pod-a", "ctl-a")
	created, _, err := registry.Register(in)
	if err != nil {
		t.Fatal(err)
	}
	overlap := testInstance("node-a", 90, 2, start.Add(time.Minute), "pod-b", "ctl-b")
	if _, _, err := registry.Register(overlap); !errors.Is(err, ErrInstanceConflict) {
		t.Fatalf("expected overlap conflict, got %v", err)
	}
	next := created.Workload
	next.PodUID = "pod-c"
	if _, err := registry.Rebind(created.Key, next, created.Version+10, time.Now().UTC()); !errors.Is(err, ErrStaleVersion) {
		t.Fatalf("expected stale version, got %v", err)
	}
}

func TestRegistrySnapshotRoundTripPreservesMembership(t *testing.T) {
	registry := NewRegistry()
	start := time.Now().UTC().Add(-time.Minute)
	for i := uint64(1); i <= 3; i++ {
		in := testInstance("node-a", 100+i, 1, start, "pod-a", "ctl-a")
		if _, _, err := registry.Register(in); err != nil {
			t.Fatal(err)
		}
	}
	restored := NewRegistry()
	if err := restored.Restore(registry.Snapshot()); err != nil {
		t.Fatal(err)
	}
	members := restored.Members("controller", "ctl-a", time.Now().UTC())
	if len(members) != 3 {
		t.Fatalf("got %d members", len(members))
	}
}
