package history

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"metricferry/identity"
	"metricferry/sampler"
)

type LegacyResolver interface {
	ResolveLegacy(node, containerName, podName string, observed time.Time) identity.Resolution
}

type RegistryLegacyResolver struct{ Registry *identity.Registry }

func (r RegistryLegacyResolver) ResolveLegacy(node, containerName, podName string, observed time.Time) identity.Resolution {
	if r.Registry == nil {
		return identity.Resolution{State: identity.UnknownCgroup, Reason: "registry is unavailable"}
	}
	snapshot := r.Registry.Snapshot()
	var matches []identity.Instance
	for _, in := range snapshot.Instances {
		// Names narrow the search but never decide it: the candidate must
		// still contain the observed moment under the half-open lifetime
		// rule, so a handoff boundary can match the successor only.
		if in.Key.Node == node && in.Name == containerName && in.Workload.PodName == podName && in.Contains(observed) {
			matches = append(matches, in)
		}
	}
	if len(matches) == 1 {
		return identity.Resolution{State: identity.Resolved, Instance: &matches[0]}
	}
	keys := make([]identity.InstanceKey, 0, len(matches))
	for _, in := range matches {
		keys = append(keys, in.Key)
	}
	if len(keys) > 1 {
		return identity.Resolution{State: identity.Ambiguous, Candidates: keys, Reason: "legacy name matches multiple lifetimes"}
	}
	return identity.Resolution{State: identity.UnknownCgroup, Reason: "legacy sample has no matching lifetime"}
}

func MigrateV1(path string, resolver LegacyResolver, batchPrefix string) (MigrationReport, error) {
	file, err := os.Open(path)
	if err != nil {
		return MigrationReport{}, err
	}
	defer file.Close()
	report := MigrationReport{Source: path, GeneratedAt: time.Now().UTC()}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 4<<20)
	line := 0
	for scanner.Scan() {
		line++
		report.Read++
		var legacy V1Sample
		if err := json.Unmarshal(scanner.Bytes(), &legacy); err != nil {
			report.Quarantined++
			report.Records = append(report.Records, MigrationRecord{SourceLine: line, State: "quarantined", Reason: "invalid json: " + err.Error()})
			continue
		}
		observed := time.UnixMilli(legacy.ObservedMillis).UTC()
		resolution := resolver.ResolveLegacy(legacy.Node, legacy.ContainerName, legacy.PodName, observed)
		if resolution.State != identity.Resolved {
			report.Quarantined++
			report.Records = append(report.Records, MigrationRecord{SourceLine: line, State: "quarantined", Reason: resolution.Reason, Candidates: resolution.Candidates})
			continue
		}
		raw := sampler.RawSample{
			Node: legacy.Node, CgroupID: resolution.Instance.Key.CgroupID,
			ObservedAt: observed, ReceivedAt: observed,
			CPUUsageNanos: legacy.CPUUsageMicros * 1000, MemoryBytes: legacy.MemoryBytes,
			WorkingSetBytes: legacy.MemoryBytes, Sequence: legacy.Sequence,
			BatchID: fmt.Sprintf("%s-%s", batchPrefix, legacy.Node), AgentVersion: "legacy-v1-migration",
		}
		key := resolution.Instance.Key
		report.Migrated++
		report.Records = append(report.Records, MigrationRecord{SourceLine: line, State: "migrated", Instance: &key, Sample: &raw})
	}
	return report, scanner.Err()
}
