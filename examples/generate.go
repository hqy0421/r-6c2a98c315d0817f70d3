//go:build ignore

// generate.go creates deterministic v1 inventory and cgroup v2 fixture data.
// It is an executable fixture, not part of the metricferry binary.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type legacy struct {
	Node           string `json:"node"`
	ContainerName  string `json:"container_name"`
	PodName        string `json:"pod_name"`
	ControllerName string `json:"controller_name"`
	ObservedMillis int64  `json:"observed_millis"`
	CPUUsageMicros uint64 `json:"cpu_usage_micros"`
	MemoryBytes    uint64 `json:"memory_bytes"`
	Sequence       uint64 `json:"sequence"`
}

func main() {
	root := "examples/fixtures"
	if len(os.Args) > 1 {
		root = os.Args[1]
	}
	base := time.Date(2026, 11, 30, 2, 0, 0, 0, time.UTC)
	if err := os.MkdirAll(filepath.Join(root, "cgroup", "kubepods.slice", "pod-a", "cri-containerd-0123456789abcdef.scope"), 0o755); err != nil {
		panic(err)
	}
	cgroup := filepath.Join(root, "cgroup", "kubepods.slice", "pod-a", "cri-containerd-0123456789abcdef.scope")
	mustWrite(filepath.Join(cgroup, "cpu.stat"), "usage_usec 2500000\nuser_usec 1700000\nsystem_usec 800000\n")
	mustWrite(filepath.Join(cgroup, "memory.current"), "104857600\n")
	mustWrite(filepath.Join(cgroup, "memory.stat"), "inactive_file 10485760\nanon 83886080\n")
	mustWrite(filepath.Join(cgroup, "memory.events"), "low 0\nhigh 2\nmax 0\noom 1\noom_kill 1\n")
	file, err := os.Create(filepath.Join(root, "v1-samples.jsonl"))
	if err != nil {
		panic(err)
	}
	enc := json.NewEncoder(file)
	rows := []legacy{
		{Node: "node-a", ContainerName: "app", PodName: "app-0", ControllerName: "orders", ObservedMillis: base.UnixMilli(), CPUUsageMicros: 100000, MemoryBytes: 64 << 20, Sequence: 1},
		{Node: "node-a", ContainerName: "app", PodName: "app-0", ControllerName: "orders", ObservedMillis: base.Add(time.Second).UnixMilli(), CPUUsageMicros: 350000, MemoryBytes: 66 << 20, Sequence: 2},
		{Node: "node-a", ContainerName: "app", PodName: "app-0", ControllerName: "orders", ObservedMillis: base.Add(2 * time.Second).UnixMilli(), CPUUsageMicros: 50000, MemoryBytes: 62 << 20, Sequence: 3},
		{Node: "node-a", ContainerName: "app", PodName: "app-0", ControllerName: "orders", ObservedMillis: base.Add(31 * time.Second).UnixMilli(), CPUUsageMicros: 90000, MemoryBytes: 60 << 20, Sequence: 4},
	}
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			panic(err)
		}
	}
	if err := file.Close(); err != nil {
		panic(err)
	}
	fmt.Println(root)
}

func mustWrite(path, value string) {
	if err := os.WriteFile(path, []byte(value), 0o644); err != nil {
		panic(err)
	}
}
