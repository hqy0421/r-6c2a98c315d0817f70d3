package aggregate

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

type Engine struct {
	mu         sync.RWMutex
	registry   *identity.Registry
	version    uint64
	intervals  map[identity.InstanceKey][]delta.Interval
	byID       map[string]delta.Interval
	rejections map[identity.InstanceKey]int
	now        func() time.Time
}

func NewEngine(registry *identity.Registry) *Engine {
	return &Engine{
		registry:   registry,
		intervals:  make(map[identity.InstanceKey][]delta.Interval),
		byID:       make(map[string]delta.Interval),
		rejections: make(map[identity.InstanceKey]int),
		now:        func() time.Time { return time.Now().UTC() },
	}
}

func (e *Engine) Add(interval delta.Interval) (bool, error) {
	if err := interval.Validate(); err != nil {
		return false, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if prior, ok := e.byID[interval.ID]; ok {
		if prior.Start.Equal(interval.Start) && prior.End.Equal(interval.End) && prior.CPUDeltaNanos == interval.CPUDeltaNanos {
			return false, nil
		}
		return false, fmt.Errorf("interval id %s conflicts with existing value", interval.ID)
	}
	e.byID[interval.ID] = interval
	list := append(e.intervals[interval.Instance], interval)
	sort.SliceStable(list, func(i, j int) bool {
		if list[i].Start.Equal(list[j].Start) {
			return list[i].End.Before(list[j].End)
		}
		return list[i].Start.Before(list[j].Start)
	})
	e.intervals[interval.Instance] = list
	e.version++
	return true, nil
}

func (e *Engine) NoteRejected(key identity.InstanceKey) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rejections[key]++
}

func (e *Engine) Query(query Query) (Result, error) {
	if err := query.Validate(); err != nil {
		return Result{}, err
	}
	lookupAt := query.End.Add(-time.Nanosecond)
	members := e.registry.Members(string(query.Kind), query.UID, lookupAt)
	result := Result{
		Kind: query.Kind, UID: query.UID, Start: query.Start, End: query.End,
		ExpectedMembers: len(members), IdentityVersion: e.registry.Version(), CalculatedAt: e.now(),
	}
	if len(members) == 0 {
		result.Status = StatusNoMembers
		result.Reasons = []string{"no registered members for stable uid"}
		return result, nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	result.AggregationVer = e.version
	window := query.End.Sub(query.Start)
	for _, member := range members {
		expected := overlapLifetime(query.Start, query.End, member.StartedAt, member.FinishedAt)
		if expected <= 0 {
			continue
		}
		all := intervalsOverlapping(e.intervals[member.Key], query.Start, query.End)
		covered, gaps := unionDuration(all, query.Start, query.End)
		if covered > expected {
			covered = expected
		}
		evidence := MemberEvidence{
			Instance: member.Key, ContainerName: member.Workload.ContainerName,
			Covered: covered, Expected: expected, Intervals: len(all),
			RejectedIntervals: e.rejections[member.Key], Gaps: gaps,
		}
		if expected > 0 {
			evidence.Coverage = float64(covered) / float64(expected)
		}
		for _, interval := range all {
			if interval.Reliability != delta.Reliable {
				evidence.RejectedIntervals++
				continue
			}
			clipped, ok := delta.Clip(interval, query.Start, query.End)
			if !ok {
				continue
			}
			evidence.CPUUsageNanos += clipped.CPUDeltaNanos
			evidence.MemoryLastBytes = clipped.MemoryEndBytes
			if clipped.MemoryPeakBytes > evidence.MemoryPeakBytes {
				evidence.MemoryPeakBytes = clipped.MemoryPeakBytes
			}
			if clipped.Uncertainty > evidence.Uncertainty {
				evidence.Uncertainty = clipped.Uncertainty
			}
			if evidence.First.IsZero() || clipped.Start.Before(evidence.First) {
				evidence.First = clipped.Start
			}
			if clipped.End.After(evidence.Last) {
				evidence.Last = clipped.End
			}
		}
		if evidence.Intervals > 0 {
			result.ObservedMembers++
		}
		result.CPUUsageNanos += evidence.CPUUsageNanos
		result.MemoryLastBytes += evidence.MemoryLastBytes
		result.MemoryPeakBytes += evidence.MemoryPeakBytes
		result.Covered += evidence.Covered
		result.Expected += evidence.Expected
		if evidence.Uncertainty > result.MaxUncertainty {
			result.MaxUncertainty = evidence.Uncertainty
		}
		for _, interval := range all {
			if interval.Reliability == delta.Reliable {
				result.OOMEvents += interval.OOMDelta
			}
		}
		result.Members = append(result.Members, evidence)
	}
	if result.Expected == 0 {
		result.Expected = time.Duration(len(members)) * window
	}
	if result.Expected > 0 {
		result.Coverage = float64(result.Covered) / float64(result.Expected)
		result.AverageCPUCores = float64(result.CPUUsageNanos) / float64(result.Expected.Nanoseconds())
	}
	minCoverage := query.MinCoverage
	if minCoverage == 0 {
		minCoverage = 0.8
	}
	switch {
	case result.Coverage >= 0.999999:
		result.Status = StatusComplete
	case result.Coverage >= minCoverage:
		result.Status = StatusPartial
		result.Reasons = append(result.Reasons, "coverage contains one or more gaps")
	default:
		result.Status = StatusInsufficient
		result.Reasons = append(result.Reasons, fmt.Sprintf("coverage %.4f is below required %.4f", result.Coverage, minCoverage))
	}
	for _, member := range result.Members {
		if member.Intervals == 0 {
			result.Reasons = append(result.Reasons, "member "+member.Instance.String()+" has no interval")
		}
		if member.RejectedIntervals > 0 {
			result.Reasons = append(result.Reasons, fmt.Sprintf("member %s has %d rejected intervals", member.Instance, member.RejectedIntervals))
		}
	}
	result.Reasons = uniqueReasons(result.Reasons)
	sort.Slice(result.Members, func(i, j int) bool { return result.Members[i].Instance.String() < result.Members[j].Instance.String() })
	return result, nil
}

func intervalsOverlapping(list []delta.Interval, start, end time.Time) []delta.Interval {
	idx := sort.Search(len(list), func(i int) bool { return list[i].End.After(start) })
	var result []delta.Interval
	for ; idx < len(list); idx++ {
		if !list[idx].Start.Before(end) {
			break
		}
		result = append(result, list[idx])
	}
	return result
}

func (e *Engine) Snapshot() Snapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := Snapshot{Version: e.version}
	for _, list := range e.intervals {
		result.Intervals = append(result.Intervals, list...)
	}
	sort.Slice(result.Intervals, func(i, j int) bool { return result.Intervals[i].ID < result.Intervals[j].ID })
	return result
}

func (e *Engine) Restore(snapshot Snapshot) error {
	for _, interval := range snapshot.Intervals {
		if _, err := e.Add(interval); err != nil {
			return err
		}
	}
	e.mu.Lock()
	if snapshot.Version > e.version {
		e.version = snapshot.Version
	}
	e.mu.Unlock()
	return nil
}
