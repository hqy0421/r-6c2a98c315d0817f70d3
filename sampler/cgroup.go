package sampler

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// CgroupReader reads cgroup v2 counters from a caller-provided root. Keeping
// the root explicit permits real /sys/fs/cgroup operation and deterministic
// fixtures without privileged mounts.
type CgroupReader struct {
	Root string
	Now  func() time.Time
}

type CgroupReading struct {
	CPUUsageNanos   uint64    `json:"cpu_usage_nanos"`
	MemoryBytes     uint64    `json:"memory_bytes"`
	WorkingSetBytes uint64    `json:"working_set_bytes"`
	OOMEvents       uint64    `json:"oom_events"`
	ObservedAt      time.Time `json:"observed_at"`
}

func (r CgroupReader) Read(relative string) (CgroupReading, error) {
	if r.Root == "" {
		r.Root = "/sys/fs/cgroup"
	}
	clean := filepath.Clean("/" + relative)
	base := filepath.Join(r.Root, clean)
	rel, err := filepath.Rel(filepath.Clean(r.Root), base)
	if err != nil || strings.HasPrefix(rel, "..") {
		return CgroupReading{}, errors.New("cgroup path escapes configured root")
	}
	cpu, err := readKV(filepath.Join(base, "cpu.stat"))
	if err != nil {
		return CgroupReading{}, err
	}
	usageUSec, ok := cpu["usage_usec"]
	if !ok {
		return CgroupReading{}, errors.New("cpu.stat has no usage_usec")
	}
	memory, err := readUintFile(filepath.Join(base, "memory.current"))
	if err != nil {
		return CgroupReading{}, err
	}
	inactive, _ := readInactiveFile(filepath.Join(base, "memory.stat"))
	events, _ := readKV(filepath.Join(base, "memory.events"))
	working := memory
	if inactive < memory {
		working = memory - inactive
	}
	now := time.Now().UTC()
	if r.Now != nil {
		now = r.Now()
	}
	return CgroupReading{
		CPUUsageNanos:   usageUSec * 1000,
		MemoryBytes:     memory,
		WorkingSetBytes: working,
		OOMEvents:       events["oom_kill"],
		ObservedAt:      now,
	}, nil
}

func readUintFile(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	value, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", path, err)
	}
	return value, nil
}

func readKV(path string) (map[string]uint64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	result := make(map[string]uint64)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse %s key %s: %w", path, fields[0], err)
		}
		result[fields[0]] = value
	}
	return result, scanner.Err()
}

func readInactiveFile(path string) (uint64, error) {
	values, err := readKV(path)
	if err != nil {
		return 0, err
	}
	if value, ok := values["inactive_file"]; ok {
		return value, nil
	}
	return 0, nil
}
