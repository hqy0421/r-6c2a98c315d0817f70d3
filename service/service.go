package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"metricferry/aggregate"
	"metricferry/delta"
	"metricferry/history"
	"metricferry/identity"
	"metricferry/sampler"
)

type Config struct {
	DataDir             string
	MaxClockDriftPPM    float64
	MaxClockExtrapolate time.Duration
	DeltaPolicy         delta.Policy
	Retention           time.Duration
}

func DefaultConfig(dir string) Config {
	return Config{
		DataDir: dir, MaxClockDriftPPM: 250, MaxClockExtrapolate: 2 * time.Minute,
		DeltaPolicy: delta.DefaultPolicy(), Retention: 24 * time.Hour,
	}
}

type Service struct {
	mu        sync.Mutex
	config    Config
	Registry  *identity.Registry
	Clocks    *sampler.ClockSet
	Receiver  *sampler.Receiver
	Delta     *delta.Engine
	Aggregate *aggregate.Engine
	History   *history.Store
	Catalog   *history.Catalog
	Log       *sampler.FrameLog
	Faults    *FaultController
	revision  uint64
	retention time.Time
	closed    bool
	warnings  []string
}

func Open(config Config) (*Service, error) {
	if config.DataDir == "" {
		return nil, errors.New("data directory is required")
	}
	if config.DeltaPolicy.MaxGap == 0 {
		config.DeltaPolicy = delta.DefaultPolicy()
	}
	if config.Retention <= 0 {
		config.Retention = 24 * time.Hour
	}
	if err := os.MkdirAll(config.DataDir, 0o750); err != nil {
		return nil, err
	}
	registry := identity.NewRegistry()
	clocks := sampler.NewClockSet(config.MaxClockDriftPPM, config.MaxClockExtrapolate)
	receiver := sampler.NewReceiver(registry, clocks)
	deltas := delta.NewEngine(config.DeltaPolicy)
	aggregates := aggregate.NewEngine(registry)
	store, err := history.OpenStore(filepath.Join(config.DataDir, "state"))
	if err != nil {
		return nil, err
	}
	catalog, err := history.OpenCatalog(filepath.Join(config.DataDir, "state", "catalog.sqlite"))
	if err != nil {
		return nil, err
	}
	log, err := sampler.OpenFrameLog(filepath.Join(config.DataDir, "samples.mfr"))
	if err != nil {
		catalog.Close()
		return nil, err
	}
	svc := &Service{
		config: config, Registry: registry, Clocks: clocks, Receiver: receiver,
		Delta: deltas, Aggregate: aggregates, History: store, Log: log,
		Catalog: catalog, Faults: NewFaultController(), retention: time.Now().UTC().Add(-config.Retention),
	}
	if store.HasCheckpoint() {
		if _, err := svc.Recover(); err != nil {
			log.Close()
			catalog.Close()
			return nil, err
		}
	}
	return svc, nil
}

func (s *Service) RegisterInstance(instance identity.Instance) (identity.Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	in, created, err := s.Registry.Register(instance)
	if err != nil {
		return identity.Instance{}, err
	}
	if created {
		if _, err := s.Log.Append(sampler.FrameIdentity, in); err != nil {
			return identity.Instance{}, err
		}
		if err := s.Catalog.PutInstance(context.Background(), in); err != nil {
			return identity.Instance{}, err
		}
	}
	return in, nil
}

func (s *Service) AddClock(anchor sampler.ClockAnchor) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.Clocks.Add(anchor); err != nil {
		return err
	}
	_, err := s.Log.Append(sampler.FrameClock, anchor)
	return err
}

type IngestReport struct {
	Batch     sampler.BatchResult `json:"batch"`
	Intervals []delta.Decision    `json:"intervals"`
	LogStart  sampler.LogPosition `json:"log_start"`
	LogEnd    sampler.LogPosition `json:"log_end"`
	Committed bool                `json:"committed"`
}

func (s *Service) Ingest(batch sampler.Batch) (IngestReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return IngestReport{}, errors.New("service is closed")
	}
	before := s.Log.Position()
	result := s.Receiver.Ingest(batch)
	report := IngestReport{Batch: result, LogStart: before}
	for _, sample := range result.Accepted {
		if _, err := s.Log.Append(sampler.FrameSample, sample); err != nil {
			return report, err
		}
		if err := s.Faults.Hit(FaultAfterLogAppend); err != nil {
			return report, err
		}
		if err := s.Faults.Hit(FaultBeforeDeltaApply); err != nil {
			return report, err
		}
		decision := s.Delta.Apply(sample)
		report.Intervals = append(report.Intervals, decision)
		if decision.Accepted && decision.Interval != nil {
			if _, err := s.Aggregate.Add(*decision.Interval); err != nil {
				return report, err
			}
			if _, err := s.Catalog.PutInterval(context.Background(), *decision.Interval); err != nil {
				return report, err
			}
			if err := s.Faults.Hit(FaultAfterAggregateApply); err != nil {
				return report, err
			}
		} else if decision.Advanced && decision.Reason != "" {
			s.Aggregate.NoteRejected(sample.Instance)
			if err := s.Catalog.PutRejected(context.Background(), sample.Instance, sample.Raw.Sequence, string(decision.Reason), decision.Detail, sample.ClusterTime); err != nil {
				return report, err
			}
		}
	}
	report.LogEnd = s.Log.Position()
	report.Committed = true
	return report, nil
}

func (s *Service) Query(query aggregate.Query) (aggregate.Result, error) {
	if query.Start.Before(s.retention) {
		result := aggregate.Result{Kind: query.Kind, UID: query.UID, Start: query.Start, End: query.End, Status: aggregate.StatusInsufficient, Reasons: []string{"requested window begins before retained history"}, CalculatedAt: time.Now().UTC()}
		return result, nil
	}
	return s.Aggregate.Query(query)
}

func (s *Service) Checkpoint() (history.Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.Faults.Hit(FaultBeforeCheckpointSave); err != nil {
		return history.Manifest{}, err
	}
	s.revision++
	position := s.Log.Position()
	checkpoint := history.Checkpoint{
		Schema: history.CurrentSchema, Revision: s.revision, CreatedAt: time.Now().UTC(),
		CommittedOffset: position.Offset, CommittedSeq: position.Sequence,
		Identity: s.Registry.Snapshot(), Receiver: s.Receiver.Frontiers(),
		Quarantine: s.Receiver.Quarantine(),
		Delta:      s.Delta.Frontiers(),
		Aggregate:  s.Aggregate.Snapshot(), ClockAnchors: s.Clocks.Anchors(), RetentionStart: s.retention,
	}
	manifest, err := s.History.Save(checkpoint)
	if err != nil {
		s.revision--
		return history.Manifest{}, err
	}
	_, _ = s.Log.Append(sampler.FrameCheckpoint, manifest)
	return manifest, nil
}

func (s *Service) Recover() (history.RecoveryReport, error) {
	checkpoint, _, err := s.History.Load()
	if err != nil {
		return history.RecoveryReport{}, err
	}
	report := history.RecoveryReport{CheckpointRevision: checkpoint.Revision, CheckpointOffset: checkpoint.CommittedOffset}
	var warnings []string
	registry := identity.NewRegistry()
	if err := registry.Restore(checkpoint.Identity); err != nil {
		return report, err
	}
	clocks := sampler.NewClockSet(s.config.MaxClockDriftPPM, s.config.MaxClockExtrapolate)
	for _, anchor := range checkpoint.ClockAnchors {
		if _, err := clocks.Add(anchor); err != nil {
			return report, err
		}
	}
	receiver := sampler.NewReceiver(registry, clocks)
	receiver.RestoreFrontiers(checkpoint.Receiver)
	// Samples isolated before the crash remain isolated after recovery.
	receiver.RestoreQuarantine(checkpoint.Quarantine)
	if len(checkpoint.Quarantine) > 0 {
		warnings = append(warnings, fmt.Sprintf("restored %d quarantined samples that remain unattributed", len(checkpoint.Quarantine)))
	}
	deltas := delta.NewEngine(s.config.DeltaPolicy)
	if err := deltas.RestoreFrontiers(checkpoint.Delta); err != nil {
		return report, err
	}
	aggregates := aggregate.NewEngine(registry)
	if err := aggregates.Restore(checkpoint.Aggregate); err != nil {
		return report, err
	}
	frames, valid, readErr := sampler.ReadFrames(filepath.Join(s.config.DataDir, "samples.mfr"), checkpoint.CommittedOffset)
	report.ValidLogBytes = valid
	if readErr != nil {
		return report, readErr
	}
	report.FramesRead = len(frames)
	seenSeq := checkpoint.CommittedSeq
	for _, frame := range frames {
		if frame.Sequence <= seenSeq {
			report.DuplicateFrames++
			continue
		}
		switch frame.Type {
		case sampler.FrameIdentity:
			var in identity.Instance
			if err := json.Unmarshal(frame.Payload, &in); err != nil {
				report.Quarantined++
				warnings = append(warnings, fmt.Sprintf("identity frame %d quarantined: %v", frame.Sequence, err))
				continue
			}
			// A conflicting identity frame cannot be merged by name or by
			// cgroup id: the concrete generation and its UIDs are immutable.
			if _, _, err := registry.Register(in); err != nil {
				if errors.Is(err, identity.ErrInstanceConflict) || errors.Is(err, identity.ErrGenerationRegress) || errors.Is(err, identity.ErrWorkloadIdentity) {
					report.Quarantined++
					warnings = append(warnings, fmt.Sprintf("identity frame %s quarantined: %v", in.Key, err))
					continue
				}
				return report, err
			}
		case sampler.FrameClock:
			var anchor sampler.ClockAnchor
			if err := json.Unmarshal(frame.Payload, &anchor); err != nil {
				report.Quarantined++
				warnings = append(warnings, fmt.Sprintf("clock frame %d quarantined: %v", frame.Sequence, err))
				continue
			}
			if _, err := clocks.Add(anchor); err != nil {
				return report, err
			}
		case sampler.FrameSample:
			var sample sampler.Sample
			if err := json.Unmarshal(frame.Payload, &sample); err != nil {
				report.Quarantined++
				warnings = append(warnings, fmt.Sprintf("sample frame %d quarantined: %v", frame.Sequence, err))
				continue
			}
			// Recovery never re-resolves by cgroup id or name. The frame's
			// concrete generation key must exist and the workload UIDs stored
			// at ingest time must still match that generation; anything else
			// is isolated rather than replayed into a successor Pod.
			registered, ok := registry.Get(sample.Instance)
			if !ok {
				report.Quarantined++
				warnings = append(warnings, fmt.Sprintf("sample frame %d quarantined: instance %s absent from restored identity", frame.Sequence, sample.Instance))
				continue
			}
			if registered.Workload.PodUID != sample.Workload.PodUID || registered.Workload.ControllerUID != sample.Workload.ControllerUID {
				report.Quarantined++
				warnings = append(warnings, fmt.Sprintf("sample frame %d quarantined: workload uid drift for %s", frame.Sequence, sample.Instance))
				continue
			}
			sample.Replay = true
			decision := deltas.Apply(sample)
			if decision.Accepted && decision.Interval != nil {
				if _, err := aggregates.Add(*decision.Interval); err != nil {
					return report, err
				}
			}
		}
		seenSeq = frame.Sequence
		report.FramesApplied++
	}
	s.mu.Lock()
	s.Registry = registry
	s.Clocks = clocks
	s.Receiver = receiver
	s.Delta = deltas
	s.Aggregate = aggregates
	s.revision = checkpoint.Revision
	s.retention = checkpoint.RetentionStart
	s.warnings = warnings
	s.mu.Unlock()
	report.Warnings = warnings
	return report, nil
}

func (s *Service) Diagnostics() map[string]any {
	position := s.Log.Position()
	stats, statsErr := s.Catalog.Stats(context.Background())
	problems, verifyErr := s.Catalog.Verify(context.Background())
	nodes := map[string]struct{}{}
	for _, in := range s.Registry.Snapshot().Instances {
		nodes[in.Key.Node] = struct{}{}
	}
	nodeNames := make([]string, 0, len(nodes))
	for node := range nodes {
		nodeNames = append(nodeNames, node)
	}
	sort.Strings(nodeNames)
	chains := make([]identity.GenerationChain, 0)
	disputes := 0
	for _, node := range nodeNames {
		for _, chain := range s.Registry.GenerationChains(node, true) {
			chains = append(chains, chain)
			disputes += len(chain.BoundaryGaps) + len(chain.Overlaps)
			if !chain.Monotonic {
				disputes++
			}
		}
	}
	s.mu.Lock()
	warnings := append([]string(nil), s.warnings...)
	s.mu.Unlock()
	return map[string]any{
		"identity_version":     s.Registry.Version(),
		"log_position":         position,
		"receiver_frontiers":   s.Receiver.Frontiers(),
		"delta_frontiers":      s.Delta.Frontiers(),
		"quarantine":           s.Receiver.Quarantine(),
		"quarantine_summary":   s.Receiver.QuarantineSummary(),
		"generation_chains":    chains,
		"generation_disputes":  disputes,
		"recovery_warnings":    warnings,
		"faults":               s.Faults.Snapshot(),
		"retention_start":      s.retention,
		"checkpoint_revision":  s.revision,
		"catalog":              stats,
		"catalog_stats_error":  errorText(statsErr),
		"catalog_problems":     problems,
		"catalog_verify_error": errorText(verifyErr),
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// RecoveryWarnings returns non-fatal integrity findings accumulated while
// replaying the frame log. Each entry corresponds to at least one quarantined
// frame, so operators can trace every isolated sample from the diagnostic
// endpoint back to its concrete frame sequence.
func (s *Service) RecoveryWarnings() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.warnings...)
}

func (s *Service) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	logErr := s.Log.Close()
	catalogErr := s.Catalog.Close()
	if logErr != nil {
		return logErr
	}
	return catalogErr
}

func (s *Service) InspectLog() ([]sampler.Frame, error) {
	frames, _, err := sampler.ReadFrames(filepath.Join(s.config.DataDir, "samples.mfr"), 0)
	return frames, err
}

func (s *Service) MigrateLegacy(path string) (history.MigrationReport, error) {
	report, err := history.MigrateV1(path, history.RegistryLegacyResolver{Registry: s.Registry}, "v1")
	if err != nil {
		return report, err
	}
	if report.Quarantined > 0 {
		_, _ = s.History.WriteQuarantine("migration-v1.json", report)
	}
	return report, nil
}

func (s *Service) SetRetention(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at.After(s.retention) {
		s.retention = at
	}
}

func (s *Service) Summary() string {
	diag := s.Diagnostics()
	keys := make([]string, 0, len(diag))
	for key := range diag {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return fmt.Sprintf("MetricFerry data=%s revision=%d identity=%d keys=%v", s.config.DataDir, s.revision, s.Registry.Version(), keys)
}
