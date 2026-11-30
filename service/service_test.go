package service

import (
	"errors"
	"testing"
	"time"

	"metricferry/aggregate"
	"metricferry/identity"
	"metricferry/sampler"
)

func setupService(t *testing.T) (*Service, time.Time) {
	t.Helper()
	svc, err := Open(DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { svc.Close() })
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	if err := svc.AddClock(sampler.ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	_, err = svc.RegisterInstance(identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 1}, Name: "app", StartedAt: base,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", PodName: "app-1", ControllerUID: "ctl-a", ControllerName: "deploy", ContainerName: "app"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return svc, base
}

func batch(base time.Time, id string, firstSeq uint64, cpus ...uint64) sampler.Batch {
	samples := make([]sampler.RawSample, len(cpus))
	for i, cpu := range cpus {
		seq := firstSeq + uint64(i)
		samples[i] = sampler.RawSample{Node: "node-a", CgroupID: 55, ObservedAt: base.Add(time.Duration(seq-1) * time.Second), ReceivedAt: base.Add(time.Duration(seq-1) * time.Second), CPUUsageNanos: cpu, MemoryBytes: 1024 + seq, WorkingSetBytes: 800, Sequence: seq, BatchID: id, ClockAnchorEpoch: 1}
	}
	return sampler.Batch{Node: "node-a", ID: id, FirstSeq: firstSeq, LastSeq: firstSeq + uint64(len(cpus)) - 1, Samples: samples, Final: true}
}

func TestServiceEndToEndCheckpointAndQuery(t *testing.T) {
	svc, base := setupService(t)
	report, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second), uint64(2*time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Intervals) != 3 || !report.Intervals[1].Accepted || !report.Intervals[2].Accepted {
		t.Fatalf("unexpected report %#v", report)
	}
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != aggregate.StatusComplete || result.CPUUsageNanos != uint64(2*time.Second) {
		t.Fatalf("unexpected query %#v", result)
	}
	manifest, err := svc.Checkpoint()
	if err != nil || manifest.Revision == 0 {
		t.Fatalf("manifest=%#v err=%v", manifest, err)
	}
}

func TestInjectedCrashLeavesReplayableLog(t *testing.T) {
	svc, base := setupService(t)
	svc.Faults.Arm(FaultAfterLogAppend, 2)
	_, err := svc.Ingest(batch(base, "b1", 1, 0, uint64(time.Second), uint64(2*time.Second)))
	if !errors.Is(err, ErrInjected) {
		t.Fatalf("expected injected error, got %v", err)
	}
	frames, err := svc.InspectLog()
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) < 4 {
		t.Fatalf("expected clock, identity and samples, got %d", len(frames))
	}
}
