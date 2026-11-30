package sampler

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"metricferry/identity"
)

type RawSample struct {
	Node             string    `json:"node"`
	CgroupID         uint64    `json:"cgroup_id"`
	ObservedAt       time.Time `json:"observed_at"`
	ReceivedAt       time.Time `json:"received_at"`
	CPUUsageNanos    uint64    `json:"cpu_usage_nanos"`
	MemoryBytes      uint64    `json:"memory_bytes"`
	WorkingSetBytes  uint64    `json:"working_set_bytes"`
	OOMEvents        uint64    `json:"oom_events"`
	Sequence         uint64    `json:"sequence"`
	BatchID          string    `json:"batch_id"`
	AgentVersion     string    `json:"agent_version"`
	ClockAnchorEpoch uint64    `json:"clock_anchor_epoch"`
}

func (s RawSample) Validate() error {
	if strings.TrimSpace(s.Node) == "" {
		return errors.New("sample node is required")
	}
	if s.CgroupID == 0 {
		return errors.New("sample cgroup id must be non-zero")
	}
	if s.ObservedAt.IsZero() {
		return errors.New("observed time is required")
	}
	if s.ReceivedAt.IsZero() {
		return errors.New("received time is required")
	}
	if s.Sequence == 0 {
		return errors.New("sequence must be non-zero")
	}
	if strings.TrimSpace(s.BatchID) == "" {
		return errors.New("batch id is required")
	}
	if s.WorkingSetBytes > s.MemoryBytes && s.MemoryBytes != 0 {
		return errors.New("working set cannot exceed memory usage")
	}
	return nil
}

type Sample struct {
	Raw            RawSample            `json:"raw"`
	Instance       identity.InstanceKey `json:"instance"`
	Workload       identity.WorkloadRef `json:"workload"`
	ClusterTime    time.Time            `json:"cluster_time"`
	Uncertainty    time.Duration        `json:"uncertainty"`
	IdentityVer    uint64               `json:"identity_version"`
	CalibrationVer uint64               `json:"calibration_version"`
	IngestedAt     time.Time            `json:"ingested_at"`
	Replay         bool                 `json:"replay"`
}

func (s Sample) ID() string {
	return fmt.Sprintf("%s/%s/%d", s.Raw.Node, s.Raw.BatchID, s.Raw.Sequence)
}

func (s Sample) Validate() error {
	if err := s.Raw.Validate(); err != nil {
		return err
	}
	if err := s.Instance.Validate(); err != nil {
		return err
	}
	if s.ClusterTime.IsZero() {
		return errors.New("cluster time is required")
	}
	if s.Uncertainty < 0 {
		return errors.New("clock uncertainty cannot be negative")
	}
	return nil
}

type Batch struct {
	Node      string      `json:"node"`
	ID        string      `json:"id"`
	FirstSeq  uint64      `json:"first_sequence"`
	LastSeq   uint64      `json:"last_sequence"`
	Samples   []RawSample `json:"samples"`
	Final     bool        `json:"final"`
	CreatedAt time.Time   `json:"created_at"`
}

func (b Batch) Validate() error {
	if strings.TrimSpace(b.Node) == "" || strings.TrimSpace(b.ID) == "" {
		return errors.New("batch node and id are required")
	}
	if len(b.Samples) == 0 {
		return errors.New("batch must contain samples")
	}
	if b.FirstSeq == 0 || b.LastSeq < b.FirstSeq {
		return errors.New("invalid batch sequence range")
	}
	seen := make(map[uint64]struct{}, len(b.Samples))
	for _, sample := range b.Samples {
		if err := sample.Validate(); err != nil {
			return err
		}
		if sample.Node != b.Node || sample.BatchID != b.ID {
			return errors.New("sample identity does not match batch")
		}
		if sample.Sequence < b.FirstSeq || sample.Sequence > b.LastSeq {
			return errors.New("sample sequence is outside declared range")
		}
		if _, exists := seen[sample.Sequence]; exists {
			return fmt.Errorf("duplicate sequence %d inside batch", sample.Sequence)
		}
		seen[sample.Sequence] = struct{}{}
	}
	return nil
}

type RejectReason string

const (
	RejectInvalid       RejectReason = "invalid"
	RejectDuplicate     RejectReason = "duplicate"
	RejectStaleSequence RejectReason = "stale_sequence"
	RejectClock         RejectReason = "clock_unusable"
	RejectIdentity      RejectReason = "identity_unresolved"
	RejectGap           RejectReason = "sequence_gap"
)

type Rejected struct {
	Raw           RawSample                `json:"sample"`
	Reason        RejectReason             `json:"reason"`
	State         identity.ResolutionState `json:"resolution_state,omitempty"`
	Detail        string                   `json:"detail"`
	Candidates    []identity.InstanceKey   `json:"candidates,omitempty"`
	ObservedAt    time.Time                `json:"observed_at,omitempty"`
	QuarantinedAt time.Time                `json:"quarantined_at"`
	Replay        bool                     `json:"replay,omitempty"`
}

type BatchResult struct {
	Node          string     `json:"node"`
	BatchID       string     `json:"batch_id"`
	Accepted      []Sample   `json:"accepted"`
	Rejected      []Rejected `json:"rejected"`
	Duplicate     int        `json:"duplicate_count"`
	FirstAccepted uint64     `json:"first_accepted"`
	LastAccepted  uint64     `json:"last_accepted"`
	GapStart      uint64     `json:"gap_start,omitempty"`
	GapEnd        uint64     `json:"gap_end,omitempty"`
	Complete      bool       `json:"complete"`
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
