package sampler

import (
	"testing"
	"time"

	"metricferry/identity"
)

func registryWithTwoGenerations(t *testing.T) (*identity.Registry, time.Time, time.Time) {
	t.Helper()
	registry := identity.NewRegistry()
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	handoff := start.Add(time.Minute)
	old := identity.Instance{
		Key:  identity.InstanceKey{Node: "node-a", CgroupID: 777, Generation: 1},
		Name: "worker", StartedAt: start,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-old", PodName: "worker", ControllerUID: "ctl-old", ControllerName: "deploy", ContainerName: "app"},
		Source:   "test",
	}
	if _, _, err := registry.Register(old); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Finish(old.Key, handoff); err != nil {
		t.Fatal(err)
	}
	next := identity.Instance{
		Key:  identity.InstanceKey{Node: "node-a", CgroupID: 777, Generation: 2},
		Name: "worker", StartedAt: handoff,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-new", PodName: "worker", ControllerUID: "ctl-new", ControllerName: "deploy", ContainerName: "app"},
		Source:   "test",
	}
	if _, _, err := registry.Register(next); err != nil {
		t.Fatal(err)
	}
	return registry, start, handoff
}

func calibratedClock(t *testing.T) *ClockSet {
	t.Helper()
	clocks := NewClockSet(250, time.Hour)
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if _, err := clocks.Add(ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	return clocks
}

func rawSample(at time.Time, seq uint64, cgroup uint64) RawSample {
	return RawSample{
		Node: "node-a", CgroupID: cgroup, ObservedAt: at, ReceivedAt: at,
		CPUUsageNanos: uint64(seq) * uint64(time.Second), MemoryBytes: 2048, WorkingSetBytes: 1024,
		Sequence: seq, BatchID: "b", ClockAnchorEpoch: 1,
	}
}

func TestReceiverAttributesByGenerationAndQuarantinesBoundary(t *testing.T) {
	registry, start, handoff := registryWithTwoGenerations(t)
	receiver := NewReceiver(registry, calibratedClock(t))

	// Sample before the handoff resolves to generation 1 even though the
	// workload name "worker" is identical across both generations.
	before := Batch{Node: "node-a", ID: "b", FirstSeq: 1, LastSeq: 1, Final: true,
		Samples: []RawSample{rawSample(start.Add(10*time.Second), 1, 777)}}
	result := receiver.Ingest(before)
	if len(result.Accepted) != 1 || result.Accepted[0].Instance.Generation != 1 || result.Accepted[0].Workload.PodUID != "pod-old" {
		t.Fatalf("pre-handoff sample must belong to generation 1, got %#v", result)
	}

	// A sample whose calibrated uncertainty window straddles the boundary is
	// isolated with both generations as candidates — never guessed onto the
	// currently running Pod.
	clocks := receiver.clocks
	anchor := ClockAnchor{Node: "node-a", Epoch: 2, NodeTime: start, ClusterTime: start, Uncertainty: 10 * time.Second}
	if _, err := clocks.Add(anchor); err != nil {
		t.Fatal(err)
	}
	straddling := Batch{Node: "node-a", ID: "b2", FirstSeq: 2, LastSeq: 2, Final: true,
		Samples: []RawSample{func() RawSample {
			s := rawSample(handoff, 2, 777)
			s.BatchID = "b2"
			s.ClockAnchorEpoch = 2
			return s
		}()}}
	result = receiver.Ingest(straddling)
	if len(result.Accepted) != 0 || len(result.Rejected) != 1 {
		t.Fatalf("boundary-straddling sample must be rejected, got %#v", result)
	}
	rejected := result.Rejected[0]
	if rejected.State != identity.Ambiguous || rejected.Reason != RejectIdentity {
		t.Fatalf("expected an identity ambiguity, got %#v", rejected)
	}
	if len(rejected.Candidates) != 2 || rejected.ObservedAt.IsZero() || rejected.QuarantinedAt.IsZero() {
		t.Fatalf("quarantined sample must carry candidates and timestamps, got %#v", rejected)
	}
	quarantined := receiver.Quarantine()
	if len(quarantined) != 1 {
		t.Fatalf("expected one quarantined sample, got %d", len(quarantined))
	}
	summary := receiver.QuarantineSummary()
	if summary[string(identity.Ambiguous)] != 1 {
		t.Fatalf("quarantine summary must expose the adjudication state, got %#v", summary)
	}
}

func TestReceiverReplayKeepsUnresolvableSampleQuarantined(t *testing.T) {
	registry, start, _ := registryWithTwoGenerations(t)
	receiver := NewReceiver(registry, calibratedClock(t))

	// Unknown cgroup id: quarantined, and replay cannot re-attribute it.
	unknown := Batch{Node: "node-a", ID: "b", FirstSeq: 1, LastSeq: 1, Final: true,
		Samples: []RawSample{rawSample(start.Add(time.Second), 1, 999)}}
	result := receiver.Ingest(unknown)
	if len(result.Accepted) != 0 || result.Rejected[0].State != identity.UnknownCgroup {
		t.Fatalf("unknown cgroup must be quarantined with its state, got %#v", result)
	}
	replay := receiver.ReplayQuarantine()
	if len(replay.Accepted) != 0 || len(replay.Rejected) != 1 {
		t.Fatalf("unresolvable sample must remain quarantined after replay, got %#v", replay)
	}
	if replay.Rejected[0].State != identity.UnknownCgroup {
		t.Fatalf("replay must preserve the adjudication state, got %#v", replay.Rejected[0])
	}

	// Once the exact generation is registered (e.g. delayed identity event),
	// replay attributes it to that concrete generation — still never by name.
	missing := identity.Instance{
		Key:  identity.InstanceKey{Node: "node-a", CgroupID: 999, Generation: 1},
		Name: "latecomer", StartedAt: start,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-late", ControllerUID: "ctl-late", ContainerName: "app"},
		Source:   "test",
	}
	if _, _, err := registry.Register(missing); err != nil {
		t.Fatal(err)
	}
	replay = receiver.ReplayQuarantine()
	if len(replay.Accepted) != 1 || replay.Accepted[0].Instance.CgroupID != 999 || replay.Accepted[0].Workload.PodUID != "pod-late" {
		t.Fatalf("replay after registration must attribute by concrete generation, got %#v", replay)
	}
	if len(receiver.Quarantine()) != 0 {
		t.Fatal("resolved sample must leave the quarantine")
	}
}

func TestReceiverQuarantineSurvivesRestore(t *testing.T) {
	registry, start, _ := registryWithTwoGenerations(t)
	receiver := NewReceiver(registry, calibratedClock(t))
	unknown := Batch{Node: "node-a", ID: "b", FirstSeq: 1, LastSeq: 1, Final: true,
		Samples: []RawSample{rawSample(start.Add(time.Second), 1, 4242)}}
	if result := receiver.Ingest(unknown); len(result.Rejected) != 1 {
		t.Fatalf("expected rejection, got %#v", result)
	}
	saved := receiver.Quarantine()

	restored := NewReceiver(identity.NewRegistry(), calibratedClock(t))
	restored.RestoreQuarantine(saved)
	again := restored.Quarantine()
	if len(again) != 1 || again[0].Raw.CgroupID != 4242 || again[0].State != identity.UnknownCgroup {
		t.Fatalf("quarantine must survive checkpoint restore unchanged, got %#v", again)
	}
}
