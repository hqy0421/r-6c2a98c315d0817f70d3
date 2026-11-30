package delta

import (
	"testing"
	"time"

	"metricferry/identity"
	"metricferry/sampler"
)

func sample(key identity.InstanceKey, sequence, cpu uint64, at time.Time) sampler.Sample {
	return sampler.Sample{
		Raw:      sampler.RawSample{Node: key.Node, CgroupID: key.CgroupID, ObservedAt: at, ReceivedAt: at, CPUUsageNanos: cpu, MemoryBytes: 100, WorkingSetBytes: 80, Sequence: sequence, BatchID: "b"},
		Instance: key, Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod", ContainerName: "app"},
		ClusterTime: at, Uncertainty: time.Millisecond, IdentityVer: 1, CalibrationVer: 1,
	}
}

func TestCounterResetAdvancesWithoutProducingNegativeInterval(t *testing.T) {
	engine := NewEngine(DefaultPolicy())
	key := identity.InstanceKey{Node: "n", CgroupID: 1, Generation: 1}
	base := time.Now().UTC()
	engine.Apply(sample(key, 1, 1000, base))
	reset := engine.Apply(sample(key, 2, 100, base.Add(time.Second)))
	if reset.Reason != CounterReset || reset.Accepted || !reset.Advanced {
		t.Fatalf("unexpected reset decision %#v", reset)
	}
	normal := engine.Apply(sample(key, 3, 200, base.Add(2*time.Second)))
	if !normal.Accepted || normal.Interval.CPUDeltaNanos != 100 {
		t.Fatalf("unexpected post-reset interval %#v", normal)
	}
}

func TestSequenceGapDoesNotBridgeEndpoints(t *testing.T) {
	engine := NewEngine(DefaultPolicy())
	key := identity.InstanceKey{Node: "n", CgroupID: 2, Generation: 1}
	base := time.Now().UTC()
	engine.Apply(sample(key, 1, 10, base))
	gap := engine.Apply(sample(key, 4, 40, base.Add(time.Second)))
	if gap.Reason != SequenceGap || !gap.Advanced {
		t.Fatalf("unexpected gap %#v", gap)
	}
	next := engine.Apply(sample(key, 5, 50, base.Add(2*time.Second)))
	if !next.Accepted || next.Interval.CPUDeltaNanos != 10 {
		t.Fatalf("gap was incorrectly bridged %#v", next)
	}
}
