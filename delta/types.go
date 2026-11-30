package delta

import (
	"errors"
	"fmt"
	"math"
	"time"

	"metricferry/identity"
	"metricferry/sampler"
)

type Reliability string

const (
	Reliable          Reliability = "reliable"
	CounterReset      Reliability = "counter_reset"
	ClockReversed     Reliability = "clock_reversed"
	ClockUncertain    Reliability = "clock_uncertain"
	SequenceGap       Reliability = "sequence_gap"
	GenerationChanged Reliability = "generation_changed"
	RateImpossible    Reliability = "rate_impossible"
	DuplicateEndpoint Reliability = "duplicate_endpoint"
)

type Interval struct {
	ID               string               `json:"id"`
	Instance         identity.InstanceKey `json:"instance"`
	Workload         identity.WorkloadRef `json:"workload"`
	Start            time.Time            `json:"start"`
	End              time.Time            `json:"end"`
	StartSequence    uint64               `json:"start_sequence"`
	EndSequence      uint64               `json:"end_sequence"`
	CPUStartNanos    uint64               `json:"cpu_start_nanos"`
	CPUEndNanos      uint64               `json:"cpu_end_nanos"`
	CPUDeltaNanos    uint64               `json:"cpu_delta_nanos"`
	WallNanos        int64                `json:"wall_nanos"`
	CPUCores         float64              `json:"cpu_cores"`
	MemoryStartBytes uint64               `json:"memory_start_bytes"`
	MemoryEndBytes   uint64               `json:"memory_end_bytes"`
	MemoryPeakBytes  uint64               `json:"memory_peak_bytes"`
	OOMDelta         uint64               `json:"oom_delta"`
	Uncertainty      time.Duration        `json:"uncertainty"`
	Reliability      Reliability          `json:"reliability"`
	Reason           string               `json:"reason,omitempty"`
	IdentityVersion  uint64               `json:"identity_version"`
	CalibrationVer   uint64               `json:"calibration_version"`
	CreatedAt        time.Time            `json:"created_at"`
}

func (i Interval) Validate() error {
	if i.ID == "" {
		return errors.New("interval id is required")
	}
	if err := i.Instance.Validate(); err != nil {
		return err
	}
	if i.Start.IsZero() || i.End.IsZero() || !i.End.After(i.Start) {
		return errors.New("interval end must be after start")
	}
	if i.WallNanos != i.End.Sub(i.Start).Nanoseconds() {
		return errors.New("wall duration does not match interval bounds")
	}
	if math.IsNaN(i.CPUCores) || math.IsInf(i.CPUCores, 0) || i.CPUCores < 0 {
		return errors.New("cpu rate is invalid")
	}
	return nil
}

func intervalID(first, second sampler.Sample) string {
	return fmt.Sprintf("%s:%d-%d", first.Instance.String(), first.Raw.Sequence, second.Raw.Sequence)
}

type Decision struct {
	Interval *Interval      `json:"interval,omitempty"`
	Endpoint sampler.Sample `json:"endpoint"`
	Accepted bool           `json:"accepted"`
	Advanced bool           `json:"advanced"`
	Reason   Reliability    `json:"reason"`
	Detail   string         `json:"detail,omitempty"`
}

type Frontier struct {
	Instance identity.InstanceKey `json:"instance"`
	Sample   sampler.Sample       `json:"sample"`
	Version  uint64               `json:"version"`
}

type Policy struct {
	MaxClockUncertainty time.Duration `json:"max_clock_uncertainty"`
	MaxGap              time.Duration `json:"max_gap"`
	MaxCPUCores         float64       `json:"max_cpu_cores"`
	RequireConsecutive  bool          `json:"require_consecutive"`
}

func DefaultPolicy() Policy {
	return Policy{
		MaxClockUncertainty: 250 * time.Millisecond,
		MaxGap:              2 * time.Minute,
		MaxCPUCores:         1024,
		RequireConsecutive:  true,
	}
}
