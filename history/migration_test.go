package history

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"metricferry/identity"
)

func TestMigrateV1AttributesByLifetimeAndQuarantinesUnplaceableRows(t *testing.T) {
	registry := identity.NewRegistry()
	start := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	handoff := start.Add(20 * time.Second)
	first := identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 11, Generation: 1}, Name: "app", StartedAt: start, FinishedAt: &handoff,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", PodName: "app-0", ControllerUID: "ctl-a", ControllerName: "orders", ContainerName: "app"},
	}
	if _, _, err := registry.Register(first); err != nil {
		t.Fatal(err)
	}
	second := identity.Instance{
		Key: identity.InstanceKey{Node: "node-a", CgroupID: 11, Generation: 2}, Name: "app", StartedAt: handoff,
		Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-b", PodName: "app-0", ControllerUID: "ctl-b", ControllerName: "orders", ContainerName: "app"},
	}
	if _, _, err := registry.Register(second); err != nil {
		t.Fatal(err)
	}
	// Legacy rows carry names only. A row inside generation 1 and a row exactly
	// on the half-open handoff (successor only) both resolve to one concrete
	// generation; a row before every lifetime cannot be placed and is
	// quarantined rather than guessed onto whichever Pod reused the name.
	rows := []string{
		`{"node":"node-a","container_name":"app","pod_name":"app-0","controller_name":"orders","observed_millis":` + strconv.FormatInt(start.Add(5*time.Second).UnixMilli(), 10) + `,"cpu_usage_micros":1000,"memory_bytes":1024,"sequence":1}`,
		`{"node":"node-a","container_name":"app","pod_name":"app-0","controller_name":"orders","observed_millis":` + strconv.FormatInt(handoff.UnixMilli(), 10) + `,"cpu_usage_micros":2000,"memory_bytes":1024,"sequence":2}`,
		`{"node":"node-a","container_name":"app","pod_name":"app-0","controller_name":"orders","observed_millis":` + strconv.FormatInt(start.Add(-time.Minute).UnixMilli(), 10) + `,"cpu_usage_micros":3000,"memory_bytes":1024,"sequence":3}`,
	}
	path := filepath.Join(t.TempDir(), "legacy.jsonl")
	if err := os.WriteFile(path, []byte(strings.Join(rows, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := MigrateV1(path, RegistryLegacyResolver{Registry: registry}, "v1")
	if err != nil {
		t.Fatal(err)
	}
	if report.Read != 3 || report.Migrated != 2 || report.Quarantined != 1 {
		t.Fatalf("expected 2 migrations and 1 quarantine, got %#v", report)
	}
	boundaryMigrated := false
	for _, record := range report.Records {
		switch record.State {
		case "migrated":
			if record.Instance == nil {
				t.Fatalf("migrated row must record its concrete instance: %#v", record)
			}
			if record.SourceLine == 2 && record.Instance.Generation != 2 {
				t.Fatalf("handoff boundary row must migrate to generation 2, got %#v", record.Instance)
			}
			if record.SourceLine == 1 && record.Instance.Generation != 1 {
				t.Fatalf("pre-handoff row must migrate to generation 1, got %#v", record.Instance)
			}
			boundaryMigrated = boundaryMigrated || record.SourceLine == 2
		case "quarantined":
			if record.SourceLine != 3 || record.Reason == "" {
				t.Fatalf("only the unplaceable row should be quarantined with a reason: %#v", record)
			}
		}
	}
	if !boundaryMigrated {
		t.Fatal("boundary row was not migrated")
	}
}
