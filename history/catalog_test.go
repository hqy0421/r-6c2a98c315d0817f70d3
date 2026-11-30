package history

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

func TestCatalogIndexesIntervalsAndProtectsRetention(t *testing.T) {
	ctx := context.Background()
	catalog, err := OpenCatalog(filepath.Join(t.TempDir(), "catalog.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer catalog.Close()
	base := time.Now().UTC().Add(-2 * time.Hour)
	in := identity.Instance{
		Key: identity.InstanceKey{Node: "n", CgroupID: 7, Generation: 1}, Name: "app", StartedAt: base,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod", ControllerUID: "ctl", ContainerName: "app"}, Version: 1,
	}
	if err := catalog.PutInstance(ctx, in); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		start := base.Add(time.Duration(i) * time.Minute)
		interval := delta.Interval{ID: "i" + string(rune('0'+i)), Instance: in.Key, Workload: in.Workload,
			Start: start, End: start.Add(time.Minute), StartSequence: uint64(i + 1), EndSequence: uint64(i + 2),
			CPUDeltaNanos: 1, WallNanos: time.Minute.Nanoseconds(), CPUCores: 1.0 / float64(time.Minute.Nanoseconds()), Reliability: delta.Reliable}
		if _, err := catalog.PutInterval(ctx, interval); err != nil {
			t.Fatal(err)
		}
	}
	plan, err := catalog.PlanRetention(ctx, base.Add(3*time.Minute), base.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if !plan.EffectiveBefore.Equal(base.Add(2*time.Minute)) || plan.CandidateCount != 2 {
		t.Fatalf("unexpected plan %#v", plan)
	}
	result, err := catalog.ApplyRetention(ctx, plan, false)
	if err != nil {
		t.Fatal(err)
	}
	if result.Deleted != 2 {
		t.Fatalf("deleted %d", result.Deleted)
	}
	intervals, err := catalog.Intervals(ctx, []identity.InstanceKey{in.Key}, base, base.Add(4*time.Minute))
	if err != nil || len(intervals) != 1 {
		t.Fatalf("intervals=%d err=%v", len(intervals), err)
	}
}

func TestCatalogRejectsIntervalWithoutInstance(t *testing.T) {
	catalog, err := OpenCatalog(filepath.Join(t.TempDir(), "catalog.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer catalog.Close()
	base := time.Now().UTC()
	_, err = catalog.PutInterval(context.Background(), delta.Interval{
		ID: "orphan", Instance: identity.InstanceKey{Node: "n", CgroupID: 99, Generation: 1},
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "p", ContainerName: "c"},
		Start:    base, End: base.Add(time.Second), StartSequence: 1, EndSequence: 2,
		WallNanos: time.Second.Nanoseconds(), Reliability: delta.Reliable,
	})
	if err == nil {
		t.Fatal("expected foreign key error")
	}
}
