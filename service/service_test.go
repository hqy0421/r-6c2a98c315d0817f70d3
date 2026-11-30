package service

import (
	"errors"
	"strings"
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

func rollingGenerations(t *testing.T, svc *Service, base time.Time) time.Time {
	t.Helper()
	handoff := base.Add(30 * time.Second)
	old, ok := svc.Registry.Get(identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 1})
	if !ok {
		t.Fatal("base generation missing")
	}
	if _, err := svc.Registry.Finish(old.Key, handoff); err != nil {
		t.Fatal(err)
	}
	next := identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 2}, Name: "app", StartedAt: handoff,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-b", PodName: "app-2", ControllerUID: "ctl-b", ControllerName: "deploy", ContainerName: "app"},
	}
	if _, err := svc.RegisterInstance(next); err != nil {
		t.Fatal(err)
	}
	return handoff
}

func TestRecoveryPreservesGenerationBoundariesAndUIDs(t *testing.T) {
	svc, base := setupService(t)
	handoff := rollingGenerations(t, svc, base)
	// Samples for both generations land before the checkpoint.
	oldBatch := batch(base, "b-old", 1, 0, uint64(time.Second))
	if _, err := svc.Ingest(oldBatch); err != nil {
		t.Fatal(err)
	}
	newBatch := batch(handoff, "b-new", 10, uint64(3*time.Second), uint64(4*time.Second))
	if _, err := svc.Ingest(newBatch); err != nil {
		t.Fatal(err)
	}
	manifest, err := svc.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	// Reopen the same data directory: recovery must rebuild generations from
	// the concrete keys and UIDs, not from the shared workload name "app".
	reopened, err := Open(DefaultConfig(svc.config.DataDir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	if reopened.Registry.Version() != svc.Registry.Version() {
		t.Fatalf("identity version %d != %d after recovery", reopened.Registry.Version(), svc.Registry.Version())
	}
	oldResolution := reopened.Registry.Resolve("node-a", 55, base.Add(time.Second))
	if oldResolution.State != identity.Resolved || oldResolution.Instance.Workload.PodUID != "pod-a" {
		t.Fatalf("old generation must keep pod-a after restart, got %#v", oldResolution)
	}
	newResolution := reopened.Registry.Resolve("node-a", 55, handoff)
	if newResolution.State != identity.Resolved || newResolution.Instance.Key.Generation != 2 || newResolution.Instance.Workload.PodUID != "pod-b" {
		t.Fatalf("handoff boundary must stay with generation 2 / pod-b, got %#v", newResolution)
	}
	_ = manifest
	diag := reopened.Diagnostics()
	chains, _ := diag["generation_chains"].([]identity.GenerationChain)
	found := false
	for _, chain := range chains {
		if chain.CgroupID == 55 && len(chain.Links) == 2 && chain.Monotonic {
			found = true
		}
	}
	if !found {
		t.Fatalf("diagnostics must expose the two-generation chain, got %#v", diag["generation_chains"])
	}
}

func TestRecoveryReplaysPostCheckpointFramesAgainstRestoredGenerations(t *testing.T) {
	svc, base := setupService(t)
	handoff := rollingGenerations(t, svc, base)
	if _, err := svc.Ingest(batch(base, "b-old", 1, 0, uint64(time.Second))); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Frames appended after the checkpoint are replayed against the restored
	// registry. The new-generation sample must attach to generation 2.
	if _, err := svc.Ingest(batch(handoff, "b-new", 10, uint64(3*time.Second), uint64(4*time.Second))); err != nil {
		t.Fatal(err)
	}
	report, err := svc.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if report.FramesRead == 0 || report.Quarantined != 0 {
		t.Fatalf("clean tail must replay without quarantine, got %#v", report)
	}
	if len(svc.RecoveryWarnings()) != 0 {
		t.Fatalf("clean recovery must not produce warnings, got %v", svc.RecoveryWarnings())
	}
	diag := svc.Diagnostics()
	if diag["generation_disputes"].(int) != 0 {
		t.Fatalf("clean handoff must report zero disputes, got %v", diag["generation_disputes"])
	}
	// A query against the new controller UID sees only generation 2 evidence.
	// batch() offsets sample times by sequence, so seq 10/11 land at +9s/+10s.
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "ctl-b", Start: handoff.Add(8 * time.Second), End: handoff.Add(11 * time.Second), MinCoverage: 0})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status == aggregate.StatusNoMembers || result.CPUUsageNanos == 0 {
		t.Fatalf("new generation must be queryable after replay, got %#v", result)
	}
}

func TestRecoveryQuarantinesUIDDriftAndConflictingIdentityFrames(t *testing.T) {
	svc, base := setupService(t)
	handoff := rollingGenerations(t, svc, base)
	if _, err := svc.Ingest(batch(base, "b-old", 1, 0, uint64(time.Second))); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Hand-craft a sample frame that claims generation 2 but carries the
	// predecessor Pod UID. Replay must isolate it instead of feeding it into
	// the successor generation's delta frontier.
	drifted := sampler.Sample{
		Raw: sampler.RawSample{
			Node: "node-a", CgroupID: 55, ObservedAt: handoff.Add(9 * time.Second), ReceivedAt: handoff.Add(9 * time.Second),
			CPUUsageNanos: uint64(5 * time.Second), MemoryBytes: 4096, WorkingSetBytes: 2048,
			Sequence: 10, BatchID: "b-drift", ClockAnchorEpoch: 1,
		},
		Instance:    identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 2},
		Workload:    identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", ControllerUID: "ctl-a", ContainerName: "app"},
		ClusterTime: handoff.Add(9 * time.Second), Uncertainty: time.Millisecond, IdentityVer: 3, CalibrationVer: 1,
	}
	if _, err := svc.Log.Append(sampler.FrameSample, drifted); err != nil {
		t.Fatal(err)
	}
	// A generation-regressing identity frame must likewise be isolated.
	badIdentity := identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 55, Generation: 1}, Name: "app", StartedAt: handoff,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-z", ControllerUID: "ctl-z", ContainerName: "app"},
	}
	if _, err := svc.Log.Append(sampler.FrameIdentity, badIdentity); err != nil {
		t.Fatal(err)
	}
	report, err := svc.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if report.Quarantined != 2 {
		t.Fatalf("both corrupt frames must be quarantined, got %#v", report)
	}
	warnings := svc.RecoveryWarnings()
	if len(warnings) != 2 {
		t.Fatalf("each quarantined frame must leave a diagnostic warning, got %v", warnings)
	}
	joined := strings.Join(warnings, "|")
	if !strings.Contains(joined, "workload uid drift") || !strings.Contains(joined, "quarantined") {
		t.Fatalf("warnings must explain both failure modes, got %v", warnings)
	}
}

func TestQuarantinedSamplesRemainIsolatedAcrossCheckpoint(t *testing.T) {
	svc, base := setupService(t)
	// A sample for an unregistered cgroup id is isolated.
	stray := batch(base, "b-stray", 1, 0)
	stray.Samples[0].CgroupID = 8888
	report, err := svc.Ingest(stray)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Batch.Rejected) != 1 {
		t.Fatalf("stray sample must be rejected: %#v", report)
	}
	if _, err := svc.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(DefaultConfig(svc.config.DataDir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	quarantine := reopened.Receiver.Quarantine()
	if len(quarantine) != 1 || quarantine[0].Raw.CgroupID != 8888 {
		t.Fatalf("quarantine must survive restart, got %#v", quarantine)
	}
	diag := reopened.Diagnostics()
	if summary, _ := diag["quarantine_summary"].(map[string]int); summary[string(identity.UnknownCgroup)] != 1 {
		t.Fatalf("diagnostics must summarize the isolated sample, got %#v", diag["quarantine_summary"])
	}
	if warnings, _ := diag["recovery_warnings"].([]string); len(warnings) == 0 {
		t.Fatal("recovery warnings must be visible from diagnostics")
	}
}
