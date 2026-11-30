//go:build ignore

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"metricferry/aggregate"
	"metricferry/identity"
	"metricferry/sampler"
	"metricferry/service"
)

func main() {
	dir, err := os.MkdirTemp("", "metricferry-demo-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	svc, err := service.Open(service.DefaultConfig(dir))
	if err != nil {
		panic(err)
	}
	defer svc.Close()
	base := time.Date(2026, 11, 30, 2, 0, 0, 0, time.UTC)
	must(svc.AddClock(sampler.ClockAnchor{Node: "node-a", Epoch: 1, NodeTime: base, ClusterTime: base, Uncertainty: time.Millisecond, Source: "demo"}))
	_, err = svc.RegisterInstance(identity.Instance{Key: identity.InstanceKey{Node: "node-a", CgroupID: 3001, Generation: 1}, Name: "app", StartedAt: base, Workload: identity.WorkloadRef{Namespace: "prod", PodUID: "pod-a", PodName: "app-0", ControllerUID: "deploy-a", ControllerName: "orders", ContainerName: "app"}, Source: "demo"})
	must(err)
	rows := []sampler.RawSample{
		{Node: "node-a", CgroupID: 3001, ObservedAt: base, ReceivedAt: base, CPUUsageNanos: 100_000_000, MemoryBytes: 64 << 20, WorkingSetBytes: 60 << 20, Sequence: 1, BatchID: "demo-1", ClockAnchorEpoch: 1},
		{Node: "node-a", CgroupID: 3001, ObservedAt: base.Add(time.Second), ReceivedAt: base.Add(time.Second), CPUUsageNanos: 350_000_000, MemoryBytes: 66 << 20, WorkingSetBytes: 61 << 20, Sequence: 2, BatchID: "demo-1", ClockAnchorEpoch: 1},
		{Node: "node-a", CgroupID: 3001, ObservedAt: base.Add(2 * time.Second), ReceivedAt: base.Add(2 * time.Second), CPUUsageNanos: 500_000_000, MemoryBytes: 63 << 20, WorkingSetBytes: 59 << 20, Sequence: 3, BatchID: "demo-1", ClockAnchorEpoch: 1},
	}
	report, err := svc.Ingest(sampler.Batch{Node: "node-a", ID: "demo-1", FirstSeq: 1, LastSeq: 3, Samples: rows, Final: true})
	must(err)
	result, err := svc.Query(aggregate.Query{Kind: aggregate.QueryController, UID: "deploy-a", Start: base, End: base.Add(2 * time.Second), MinCoverage: 1})
	must(err)
	manifest, err := svc.Checkpoint()
	must(err)
	json.NewEncoder(os.Stdout).Encode(map[string]any{"ingest": report, "metric": result, "checkpoint": manifest})
	fmt.Fprintf(os.Stderr, "demo data: %s\n", dir)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
