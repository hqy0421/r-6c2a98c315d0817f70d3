package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type HealthState string

const (
	HealthReady    HealthState = "ready"
	HealthDegraded HealthState = "degraded"
	HealthFailed   HealthState = "failed"
)

type HealthCheck struct {
	Name       string      `json:"name"`
	State      HealthState `json:"state"`
	Detail     string      `json:"detail"`
	ObservedAt time.Time   `json:"observed_at"`
}
type HealthReport struct {
	State              HealthState   `json:"state"`
	Checks             []HealthCheck `json:"checks"`
	IdentityVersion    uint64        `json:"identity_version"`
	LogSequence        uint64        `json:"log_sequence"`
	CheckpointRevision uint64        `json:"checkpoint_revision"`
	ObservedAt         time.Time     `json:"observed_at"`
}

// Health deliberately separates readiness from completeness: a fresh service
// may accept registrations while it has no checkpoint or interval frontier.
// Failed checks mean durable state cannot be trusted; degraded checks explain
// which evidence is still absent without fabricating a successful metric.

func (s *Service) Health(ctx context.Context) HealthReport {
	report := HealthReport{State: HealthReady, IdentityVersion: s.Registry.Version(), CheckpointRevision: s.revision, ObservedAt: time.Now().UTC()}
	report.LogSequence = s.Log.Position().Sequence
	add := func(name string, state HealthState, detail string) {
		report.Checks = append(report.Checks, HealthCheck{Name: name, State: state, Detail: detail, ObservedAt: time.Now().UTC()})
		if state == HealthFailed {
			report.State = HealthFailed
		} else if state == HealthDegraded && report.State == HealthReady {
			report.State = HealthDegraded
		}
	}
	select {
	case <-ctx.Done():
		add("context", HealthFailed, ctx.Err().Error())
		return report
	default:
	}
	if problems := ValidateDataDirectory(s.config.DataDir); len(problems) > 0 {
		for _, problem := range problems {
			add("data_directory", HealthFailed, problem)
		}
	} else {
		add("data_directory", HealthReady, s.config.DataDir)
	}
	problems, err := s.Catalog.Verify(ctx)
	switch {
	case err != nil:
		add("catalog", HealthFailed, err.Error())
	case len(problems) > 0:
		add("catalog", HealthFailed, fmt.Sprintf("%d integrity problems", len(problems)))
	default:
		add("catalog", HealthReady, "sqlite integrity check ok")
	}
	if len(s.Receiver.Quarantine()) > 0 {
		add("quarantine", HealthDegraded, fmt.Sprintf("%d samples await identity or clock resolution", len(s.Receiver.Quarantine())))
	} else {
		add("quarantine", HealthReady, "empty")
	}
	diag := s.Diagnostics()
	if disputes, _ := diag["generation_disputes"].(int); disputes > 0 {
		add("generation_boundaries", HealthDegraded, fmt.Sprintf("%d cgroup handoff boundaries have gaps or overlaps; ambiguous samples are quarantined", disputes))
	} else {
		add("generation_boundaries", HealthReady, "all reused cgroup ids have monotonic, non-overlapping generations")
	}
	if warnings := s.RecoveryWarnings(); len(warnings) > 0 {
		add("recovery", HealthDegraded, fmt.Sprintf("%d recovery warnings; see diagnostics.recovery_warnings", len(warnings)))
	} else {
		add("recovery", HealthReady, "no replay warnings")
	}
	if len(s.Delta.Frontiers()) == 0 {
		add("delta_frontier", HealthDegraded, "no container has established a cumulative endpoint")
	} else {
		add("delta_frontier", HealthReady, fmt.Sprintf("%d container frontiers", len(s.Delta.Frontiers())))
	}
	if s.revision == 0 {
		add("checkpoint", HealthDegraded, "no durable checkpoint has been published")
	} else {
		add("checkpoint", HealthReady, fmt.Sprintf("revision %d", s.revision))
	}
	if info, err := os.Stat(filepath.Join(s.config.DataDir, "samples.mfr")); err != nil {
		add("frame_log", HealthFailed, err.Error())
	} else if info.Size() == 0 {
		add("frame_log", HealthDegraded, "empty frame log")
	} else {
		add("frame_log", HealthReady, fmt.Sprintf("%d bytes", info.Size()))
	}
	sort.Slice(report.Checks, func(i, j int) bool { return report.Checks[i].Name < report.Checks[j].Name })
	return report
}

func (r HealthReport) Ready() bool { return r.State == HealthReady || r.State == HealthDegraded }
func (r HealthReport) FailedChecks() []HealthCheck {
	var result []HealthCheck
	for _, check := range r.Checks {
		if check.State == HealthFailed {
			result = append(result, check)
		}
	}
	return result
}
