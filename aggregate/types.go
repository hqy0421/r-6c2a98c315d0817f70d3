package aggregate

import (
	"errors"
	"sort"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

type QueryKind string

const (
	QueryPod        QueryKind = "pod"
	QueryController QueryKind = "controller"
)

type Query struct {
	Kind        QueryKind `json:"kind"`
	UID         string    `json:"uid"`
	Start       time.Time `json:"start"`
	End         time.Time `json:"end"`
	MinCoverage float64   `json:"min_coverage"`
	MemoryMode  string    `json:"memory_mode"`
}

func (q Query) Validate() error {
	if q.Kind != QueryPod && q.Kind != QueryController {
		return errors.New("query kind must be pod or controller")
	}
	if q.UID == "" {
		return errors.New("query uid is required")
	}
	if q.Start.IsZero() || q.End.IsZero() || !q.End.After(q.Start) {
		return errors.New("query end must be after start")
	}
	if q.MinCoverage < 0 || q.MinCoverage > 1 {
		return errors.New("minimum coverage must be between zero and one")
	}
	return nil
}

type MemberEvidence struct {
	Instance          identity.InstanceKey `json:"instance"`
	ContainerName     string               `json:"container_name"`
	Covered           time.Duration        `json:"covered"`
	Expected          time.Duration        `json:"expected"`
	Coverage          float64              `json:"coverage"`
	Intervals         int                  `json:"intervals"`
	RejectedIntervals int                  `json:"rejected_intervals"`
	CPUUsageNanos     uint64               `json:"cpu_usage_nanos"`
	MemoryLastBytes   uint64               `json:"memory_last_bytes"`
	MemoryPeakBytes   uint64               `json:"memory_peak_bytes"`
	Uncertainty       time.Duration        `json:"uncertainty"`
	First             time.Time            `json:"first,omitempty"`
	Last              time.Time            `json:"last,omitempty"`
	Gaps              []Gap                `json:"gaps,omitempty"`
}

type Gap struct {
	Start  time.Time `json:"start"`
	End    time.Time `json:"end"`
	Reason string    `json:"reason"`
}

type ResultStatus string

const (
	StatusComplete     ResultStatus = "complete"
	StatusPartial      ResultStatus = "partial"
	StatusInsufficient ResultStatus = "insufficient_coverage"
	StatusNoMembers    ResultStatus = "no_members"
)

type Result struct {
	Kind            QueryKind        `json:"kind"`
	UID             string           `json:"uid"`
	Start           time.Time        `json:"start"`
	End             time.Time        `json:"end"`
	Status          ResultStatus     `json:"status"`
	CPUUsageNanos   uint64           `json:"cpu_usage_nanos"`
	AverageCPUCores float64          `json:"average_cpu_cores"`
	MemoryLastBytes uint64           `json:"memory_last_bytes"`
	MemoryPeakBytes uint64           `json:"memory_peak_bytes"`
	OOMEvents       uint64           `json:"oom_events"`
	Coverage        float64          `json:"coverage"`
	Covered         time.Duration    `json:"covered"`
	Expected        time.Duration    `json:"expected"`
	ExpectedMembers int              `json:"expected_members"`
	ObservedMembers int              `json:"observed_members"`
	MaxUncertainty  time.Duration    `json:"max_uncertainty"`
	IdentityVersion uint64           `json:"identity_version"`
	AggregationVer  uint64           `json:"aggregation_version"`
	Members         []MemberEvidence `json:"members"`
	Reasons         []string         `json:"reasons,omitempty"`
	CalculatedAt    time.Time        `json:"calculated_at"`
}

type Snapshot struct {
	Version   uint64           `json:"version"`
	Intervals []delta.Interval `json:"intervals"`
}

func uniqueReasons(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}
