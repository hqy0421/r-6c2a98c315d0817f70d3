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

func TestRegistryRejectsGenerationRegressionOnReusedCgroup(t *testing.T) {
	registry := NewRegistry()
	start := time.Date(2026, 11, 30, 2, 0, 0, 0, time.UTC)
	first := testInstance("node-a", 200, 1, start, "pod-a", "ctl-a")
	if _, _, err := registry.Register(first); err != nil {
		t.Fatal(err)
	}
	handoff := start.Add(30 * time.Second)
	if _, err := registry.Finish(first.Key, handoff); err != nil {
		t.Fatal(err)
	}
	successor := testInstance("node-a", 200, 2, handoff, "pod-b", "ctl-b")
	if _, _, err := registry.Register(successor); err != nil {
		t.Fatal(err)
	}
	// Reusing generation 1 (or any number <= 2) on the same cgroup must fail.
	// With gen 1's lifetime already finished, the concrete conflict reported is
	// the duplicate identity; either way the registration must not succeed.
	regress := testInstance("node-a", 200, 1, handoff.Add(time.Second), "pod-c", "ctl-c")
	if _, _, err := registry.Register(regress); err == nil {
		t.Fatal("reusing an existing generation number on the same cgroup must fail")
	} else if !errors.Is(err, ErrGenerationRegress) && !errors.Is(err, ErrInstanceConflict) {
		t.Fatalf("expected a generation/identity conflict, got %v", err)
	}
	regressSameNumber := testInstance("node-a", 200, 2, handoff.Add(2*time.Second), "pod-d", "ctl-d")
	if _, _, err := registry.Register(regressSameNumber); err == nil {
		t.Fatal("duplicate generation number must be rejected")
	}
	// A different node may legitimately reuse the same cgroup id and number.
	otherNode := testInstance("node-b", 200, 1, start, "pod-e", "ctl-e")
	if _, _, err := registry.Register(otherNode); err != nil {
		t.Fatalf("different node should have independent generation sequence: %v", err)
	}
}

func TestRegistryHandoffBoundaryBelongsToSuccessorOnly(t *testing.T) {
	registry := NewRegistry()
	start := time.Date(2026, 11, 30, 3, 0, 0, 0, time.UTC)
	handoff := start.Add(time.Minute)
	old := testInstance("node-a", 300, 1, start, "pod-old", "ctl-old")
	if _, _, err := registry.Register(old); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Finish(old.Key, handoff); err != nil {
		t.Fatal(err)
	}
	new := testInstance("node-a", 300, 2, handoff, "pod-new", "ctl-new")
	if _, _, err := registry.Register(new); err != nil {
		t.Fatal(err)
	}
	// Exactly at the boundary: successor only, never both.
	atBoundary := registry.Resolve("node-a", 300, handoff)
	if atBoundary.State != Resolved || atBoundary.Instance.Key.Generation != 2 {
		t.Fatalf("boundary must resolve to generation 2, got %#v", atBoundary)
	}
	// One nanosecond before: predecessor only.
	justBefore := registry.Resolve("node-a", 300, handoff.Add(-time.Nanosecond))
	if justBefore.State != Resolved || justBefore.Instance.Key.Generation != 1 {
		t.Fatalf("pre-boundary sample must resolve to generation 1, got %#v", justBefore)
	}
	// Membership at the boundary counts the successor, not both.
	oldMembers := registry.Members("pod", "pod-old", handoff)
	if len(oldMembers) != 0 {
		t.Fatalf("old pod must not own the boundary, got %d members", len(oldMembers))
	}
	newMembers := registry.Members("pod", "pod-new", handoff)
	if len(newMembers) != 1 || newMembers[0].Key.Generation != 2 {
		t.Fatalf("new pod must own the boundary, got %#v", newMembers)
	}
}

func TestRegistryOpenLifetimeRejectsAnySuccessorUntilFinished(t *testing.T) {
	registry := NewRegistry()
	start := time.Date(2026, 11, 30, 4, 0, 0, 0, time.UTC)
	handoff := start.Add(time.Minute)
	old := testInstance("node-a", 400, 1, start, "pod-old", "ctl-old")
	if _, _, err := registry.Register(old); err != nil {
		t.Fatal(err)
	}
	// While the predecessor is still open, no successor generation may exist
	// on the same cgroup id: two open lifetimes would make ownership of every
	// later moment ambiguous.
	successor := testInstance("node-a", 400, 2, handoff, "pod-new", "ctl-new")
	if _, _, err := registry.Register(successor); !errors.Is(err, ErrInstanceConflict) {
		t.Fatalf("successor registration against an open lifetime must fail, got %v", err)
	}
	if _, err := registry.Finish(old.Key, handoff); err != nil {
		t.Fatalf("clean finish at the handoff boundary should pass: %v", err)
	}
	if _, _, err := registry.Register(successor); err != nil {
		t.Fatalf("successor after the predecessor finished must register: %v", err)
	}
	// Re-finishing with a different time is rejected; the boundary is fixed.
	if _, err := registry.Finish(old.Key, handoff.Add(time.Second)); !errors.Is(err, ErrInstanceConflict) {
		t.Fatalf("moving a recorded finish must be rejected, got %v", err)
	}
}

func TestRegistryLateSampleStaysWithOldGenerationAndBoundaryAmbiguityIsQuarantined(t *testing.T) {
	registry := NewRegistry()
	start := time.Date(2026, 11, 30, 5, 0, 0, 0, time.UTC)
	handoff := start.Add(time.Minute)
	old := testInstance("node-a", 500, 1, start, "pod-old", "ctl-old")
	if _, _, err := registry.Register(old); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Finish(old.Key, handoff); err != nil {
		t.Fatal(err)
	}
	new := testInstance("node-a", 500, 2, handoff, "pod-new", "ctl-new")
	if _, _, err := registry.Register(new); err != nil {
		t.Fatal(err)
	}
	// 1. A late sample whose observed time still lies inside the finished
	// generation resolves to that generation — never to the current Pod.
	lateInside := registry.ResolveWithUncertainty("node-a", 500, handoff.Add(-5*time.Second), 0)
	if lateInside.State != Resolved || lateInside.Instance.Key.Generation != 1 {
		t.Fatalf("late sample inside the old lifetime must stay with generation 1, got %#v", lateInside)
	}
	// 2. The handoff boundary itself is owned by the successor exactly.
	atBoundary := registry.ResolveWithUncertainty("node-a", 500, handoff, 0)
	if atBoundary.State != Resolved || atBoundary.Instance.Key.Generation != 2 {
		t.Fatalf("boundary must resolve to the successor, got %#v", atBoundary)
	}
	// 3. But a sample at the boundary whose calibrated uncertainty reaches
	// back into the predecessor is ambiguous and carries both generations.
	uncertain := registry.ResolveWithUncertainty("node-a", 500, handoff, time.Second)
	if uncertain.State != Ambiguous || len(uncertain.Candidates) != 2 {
		t.Fatalf("boundary sample with spanning uncertainty must be ambiguous, got %#v", uncertain)
	}
	// 4. A sample whose instant falls inside the successor lifetime is
	// adjudicated by observed time to the successor; the guarantee is that
	// attribution is decided by the concrete (node, cgroup, generation)
	// lifetime, never by workload name, so a Pod reusing the name cannot
	// inherit another generation's samples.
	insideSuccessor := registry.ResolveWithUncertainty("node-a", 500, handoff.Add(5*time.Second), 0)
	if insideSuccessor.State != Resolved || insideSuccessor.Instance.Key.Generation != 2 {
		t.Fatalf("sample inside the successor lifetime must resolve to generation 2, got %#v", insideSuccessor)
	}
	// ...and when uncertainty reaches back across the boundary, it is
	// quarantined rather than confidently handed to either generation.
	crossing := registry.ResolveWithUncertainty("node-a", 500, handoff.Add(5*time.Second), 10*time.Second)
	if crossing.State != Ambiguous {
		t.Fatalf("uncertainty spanning the handoff must be ambiguous, got %#v", crossing)
	}
	hasOld, hasNew := false, false
	for _, candidate := range crossing.Candidates {
		if candidate.Generation == 1 {
			hasOld = true
		}
		if candidate.Generation == 2 {
			hasNew = true
		}
	}
	if !hasOld || !hasNew {
		t.Fatalf("cross-boundary sample must carry both adjacent generations, got %#v", crossing.Candidates)
	}
	// 5. A sample in an uncovered gap between generations is also non-resolved.
	gapStart := start.Add(2 * time.Minute)
	gapOld := testInstance("node-a", 501, 1, start, "pod-gap-a", "ctl-gap-a")
	if _, _, err := registry.Register(gapOld); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Finish(gapOld.Key, gapStart); err != nil {
		t.Fatal(err)
	}
	gapNew := testInstance("node-a", 501, 2, gapStart.Add(30*time.Second), "pod-gap-b", "ctl-gap-b")
	if _, _, err := registry.Register(gapNew); err != nil {
		t.Fatal(err)
	}
	gapped := registry.ResolveWithUncertainty("node-a", 501, gapStart.Add(10*time.Second), 0)
	if gapped.State == Resolved {
		t.Fatalf("sample in uncovered gap must never be attributed, got %#v", gapped)
	}
}

func TestRegistryRebindCannotReplaceAuthoritativeUIDs(t *testing.T) {
	registry := NewRegistry()
	start := time.Now().UTC().Add(-time.Minute)
	in := testInstance("node-a", 600, 1, start, "pod-a", "ctl-a")
	created, _, err := registry.Register(in)
	if err != nil {
		t.Fatal(err)
	}
	rewritten := created.Workload
	rewritten.PodUID = "pod-b"
	if _, err := registry.Rebind(created.Key, rewritten, 0, time.Now().UTC()); !errors.Is(err, ErrInstanceConflict) {
		t.Fatalf("rebinding to a different pod uid must be rejected, got %v", err)
	}
	// Name-only relabeling with identical UIDs remains allowed.
	relabel := created.Workload
	relabel.PodName = "pod-a-renamed"
	if _, err := registry.Rebind(created.Key, relabel, 0, time.Now().UTC()); err != nil {
		t.Fatalf("name-only rebind with stable uids should pass: %v", err)
	}
}

func TestRegistryRejectsWorkloadWithoutStableUIDs(t *testing.T) {
	registry := NewRegistry()
	start := time.Now().UTC().Add(-time.Minute)
	in := testInstance("node-a", 700, 1, start, "pod-a", "ctl-a")
	in.Workload.ControllerUID = ""
	if _, _, err := registry.Register(in); !errors.Is(err, ErrWorkloadIdentity) {
		t.Fatalf("missing controller uid must be rejected as an identity error, got %v", err)
	}
	// Instance.Validate catches an empty pod uid first; a present-but-blank
	// pod uid reaches the workload-identity guard and must not fall through
	// to name matching.
	in = testInstance("node-a", 700, 1, start, "pod-a", "ctl-a")
	in.Workload.PodUID = " "
	if _, _, err := registry.Register(in); err == nil {
		t.Fatal("blank pod uid must be rejected instead of matching by name")
	}
}

func TestRegistryRestoreRejectsDegradedIdentity(t *testing.T) {
	registry := NewRegistry()
	start := time.Now().UTC().Add(-time.Minute)
	good := testInstance("node-a", 800, 1, start, "pod-a", "ctl-a")
	if _, _, err := registry.Register(good); err != nil {
		t.Fatal(err)
	}
	snapshot := registry.Snapshot()
	// Tamper with the snapshot so a second generation reuses a lower number.
	snapshot.Instances = append(snapshot.Instances, testInstance("node-a", 800, 1, start.Add(time.Second), "pod-b", "ctl-b"))
	restored := NewRegistry()
	if err := restored.Restore(snapshot); err == nil {
		t.Fatal("restore must reject a snapshot with colliding generations instead of merging by name")
	}
	// A snapshot missing a controller uid cannot fall back to name matching.
	nameless := registry.Snapshot()
	nameless.Instances[0].Workload.ControllerUID = ""
	if err := NewRegistry().Restore(nameless); !errors.Is(err, ErrWorkloadIdentity) {
		t.Fatalf("restore must reject uid-less workload, got %v", err)
	}
}

func TestRegistryGenerationChainDocumentsHandoffsAndGaps(t *testing.T) {
	registry := NewRegistry()
	start := time.Date(2026, 11, 30, 6, 0, 0, 0, time.UTC)
	first := testInstance("node-a", 900, 1, start, "pod-a", "ctl-a")
	if _, _, err := registry.Register(first); err != nil {
		t.Fatal(err)
	}
	handoff := start.Add(time.Minute)
	if _, err := registry.Finish(first.Key, handoff); err != nil {
		t.Fatal(err)
	}
	second := testInstance("node-a", 900, 2, handoff.Add(30*time.Second), "pod-b", "ctl-b")
	if _, _, err := registry.Register(second); err != nil {
		t.Fatal(err)
	}
	chain, ok := registry.GenerationChain("node-a", 900)
	if !ok {
		t.Fatal("expected generation chain")
	}
	if len(chain.Links) != 2 || !chain.Monotonic {
		t.Fatalf("unexpected chain %#v", chain)
	}
	if chain.Links[0].Next == nil || chain.Links[0].Next.Generation != 2 {
		t.Fatalf("first link must point at successor: %#v", chain.Links[0])
	}
	if len(chain.BoundaryGaps) != 1 {
		t.Fatalf("expected one uncovered boundary gap, got %#v", chain.BoundaryGaps)
	}
	if chain.Links[0].PodUID != "pod-a" || chain.Links[1].PodUID != "pod-b" {
		t.Fatalf("chain must preserve per-generation pod uids: %#v", chain.Links)
	}
}
