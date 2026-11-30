package aggregate

import (
	"testing"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

func TestCoverageAccountsForMissingControllerMember(t *testing.T) {
	registry := identity.NewRegistry()
	base := time.Now().UTC().Add(-time.Minute)
	for i := uint64(1); i <= 2; i++ {
		_, _, err := registry.Register(identity.Instance{
			Key: identity.InstanceKey{Node: "n", CgroupID: i, Generation: 1}, Name: "app", StartedAt: base,
			Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-" + string(rune('0'+i)), ControllerUID: "ctl", ContainerName: "app"},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	engine := NewEngine(registry)
	interval := delta.Interval{
		ID: "i1", Instance: identity.InstanceKey{Node: "n", CgroupID: 1, Generation: 1},
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-1", ControllerUID: "ctl", ContainerName: "app"},
		Start:    base, End: base.Add(time.Minute), StartSequence: 1, EndSequence: 2,
		CPUDeltaNanos: uint64((500 * time.Millisecond).Nanoseconds()), WallNanos: time.Minute.Nanoseconds(), CPUCores: 0.5,
		MemoryEndBytes: 100, MemoryPeakBytes: 120, Reliability: delta.Reliable,
	}
	if _, err := engine.Add(interval); err != nil {
		t.Fatal(err)
	}
	result, err := engine.Query(Query{Kind: QueryController, UID: "ctl", Start: base, End: base.Add(time.Minute), MinCoverage: 0.8})
	if err != nil {
		t.Fatal(err)
	}
	if result.Coverage != 0.5 || result.Status != StatusInsufficient || result.ExpectedMembers != 2 {
		t.Fatalf("unexpected result %#v", result)
	}
}
