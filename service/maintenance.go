package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"metricferry/history"
)

type MaintenanceRequest struct {
	RetentionBefore time.Time `json:"retention_before"`
	ProtectedStart  time.Time `json:"protected_start"`
	Vacuum          bool      `json:"vacuum"`
	Verify          bool      `json:"verify"`
	Checkpoint      bool      `json:"checkpoint"`
}
type MaintenanceReport struct {
	StartedAt       time.Time                `json:"started_at"`
	FinishedAt      time.Time                `json:"finished_at"`
	Checkpoint      *history.Manifest        `json:"checkpoint,omitempty"`
	Retention       *history.RetentionResult `json:"retention,omitempty"`
	CatalogProblems []string                 `json:"catalog_problems,omitempty"`
	Files           []history.FileEvidence   `json:"files,omitempty"`
	Warnings        []string                 `json:"warnings,omitempty"`
}

func (s *Service) Maintain(ctx context.Context, request MaintenanceRequest) (MaintenanceReport, error) {
	report := MaintenanceReport{StartedAt: time.Now().UTC()}
	if request.Verify {
		problems, err := s.Catalog.Verify(ctx)
		if err != nil {
			return report, err
		}
		report.CatalogProblems = problems
		if len(problems) > 0 {
			return report, errors.New("catalog verification failed")
		}
	}
	if request.Checkpoint {
		manifest, err := s.Checkpoint()
		if err != nil {
			return report, err
		}
		report.Checkpoint = &manifest
	}
	if !request.RetentionBefore.IsZero() {
		plan, err := s.Catalog.PlanRetention(ctx, request.RetentionBefore, request.ProtectedStart)
		if err != nil {
			return report, err
		}
		result, err := s.Catalog.ApplyRetention(ctx, plan, request.Vacuum)
		if err != nil {
			return report, err
		}
		report.Retention = &result
		s.SetRetention(plan.EffectiveBefore)
	}
	manifest, err := history.BuildEvidenceManifest(s.config.DataDir, func(rel string) bool { return filepath.Ext(rel) == ".tmp" || filepath.Ext(rel) == ".lock" })
	if err != nil {
		return report, err
	}
	report.Files = manifest.Files
	report.FinishedAt = time.Now().UTC()
	return report, nil
}

type Lease struct {
	ID        string    `json:"id"`
	Start     time.Time `json:"start"`
	End       time.Time `json:"end"`
	CreatedAt time.Time `json:"created_at"`
}
type LeaseRegistry struct {
	mu     sync.Mutex
	leases map[string]Lease
}

func NewLeaseRegistry() *LeaseRegistry { return &LeaseRegistry{leases: make(map[string]Lease)} }
func (r *LeaseRegistry) Acquire(id string, start, end time.Time) (Lease, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id == "" || !end.After(start) {
		return Lease{}, errors.New("lease id and valid window are required")
	}
	if prior, ok := r.leases[id]; ok {
		return prior, nil
	}
	lease := Lease{ID: id, Start: start, End: end, CreatedAt: time.Now().UTC()}
	r.leases[id] = lease
	return lease, nil
}
func (r *LeaseRegistry) Release(id string) { r.mu.Lock(); defer r.mu.Unlock(); delete(r.leases, id) }
func (r *LeaseRegistry) ProtectedStart(now time.Time) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	var earliest time.Time
	for id, lease := range r.leases {
		if !lease.End.After(now) {
			delete(r.leases, id)
			continue
		}
		if earliest.IsZero() || lease.Start.Before(earliest) {
			earliest = lease.Start
		}
	}
	return earliest
}
func (r *LeaseRegistry) List() []Lease {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]Lease, 0, len(r.leases))
	for _, lease := range r.leases {
		result = append(result, lease)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Start.Before(result[j].Start) })
	return result
}

func ValidateDataDirectory(dir string) []string {
	var problems []string
	info, err := os.Stat(dir)
	if err != nil {
		return []string{err.Error()}
	}
	if !info.IsDir() {
		return []string{"data path is not a directory"}
	}
	required := []string{"samples.mfr", "state"}
	for _, name := range required {
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", name, err))
		}
	}
	sort.Strings(problems)
	return problems
}
