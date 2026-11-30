package aggregate

import (
	"errors"
	"sort"
	"sync"
	"time"

	"metricferry/delta"
	"metricferry/identity"
)

// WindowIndex is a read-optimized immutable-bucket index. It keeps the source
// interval intact and uses buckets only to bound candidate scans, so exact
// clipping and coverage semantics remain in Engine.Query.
type WindowIndex struct {
	mu         sync.RWMutex
	bucketSize time.Duration
	buckets    map[int64]map[string]struct{}
	intervals  map[string]delta.Interval
	instances  map[identity.InstanceKey]map[string]struct{}
	version    uint64
}

func NewWindowIndex(bucketSize time.Duration) *WindowIndex {
	if bucketSize <= 0 {
		bucketSize = time.Minute
	}
	return &WindowIndex{bucketSize: bucketSize, buckets: make(map[int64]map[string]struct{}), intervals: make(map[string]delta.Interval), instances: make(map[identity.InstanceKey]map[string]struct{})}
}

func (x *WindowIndex) bucket(at time.Time) int64 { return at.UnixNano() / x.bucketSize.Nanoseconds() }

func (x *WindowIndex) Add(interval delta.Interval) (bool, error) {
	if err := interval.Validate(); err != nil {
		return false, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if prior, ok := x.intervals[interval.ID]; ok {
		if prior.Start.Equal(interval.Start) && prior.End.Equal(interval.End) {
			return false, nil
		}
		return false, errors.New("window index interval id conflict")
	}
	x.intervals[interval.ID] = interval
	if x.instances[interval.Instance] == nil {
		x.instances[interval.Instance] = make(map[string]struct{})
	}
	x.instances[interval.Instance][interval.ID] = struct{}{}
	for bucket := x.bucket(interval.Start); bucket <= x.bucket(interval.End.Add(-time.Nanosecond)); bucket++ {
		if x.buckets[bucket] == nil {
			x.buckets[bucket] = make(map[string]struct{})
		}
		x.buckets[bucket][interval.ID] = struct{}{}
	}
	x.version++
	return true, nil
}

func (x *WindowIndex) Query(keys []identity.InstanceKey, start, end time.Time) []delta.Interval {
	if !end.After(start) || len(keys) == 0 {
		return nil
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	allowed := make(map[string]struct{})
	for _, key := range keys {
		for id := range x.instances[key] {
			allowed[id] = struct{}{}
		}
	}
	candidates := make(map[string]struct{})
	for bucket := x.bucket(start); bucket <= x.bucket(end.Add(-time.Nanosecond)); bucket++ {
		for id := range x.buckets[bucket] {
			if _, ok := allowed[id]; ok {
				candidates[id] = struct{}{}
			}
		}
	}
	result := make([]delta.Interval, 0, len(candidates))
	for id := range candidates {
		in := x.intervals[id]
		if in.End.After(start) && in.Start.Before(end) {
			result = append(result, in)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Start.Equal(result[j].Start) {
			return result[i].ID < result[j].ID
		}
		return result[i].Start.Before(result[j].Start)
	})
	return result
}

func (x *WindowIndex) DeleteBefore(boundary time.Time, protected map[string]struct{}) int {
	x.mu.Lock()
	defer x.mu.Unlock()
	deleted := 0
	for id, in := range x.intervals {
		if !in.End.After(boundary) {
			if _, keep := protected[id]; keep {
				continue
			}
			delete(x.intervals, id)
			delete(x.instances[in.Instance], id)
			deleted++
		}
	}
	if deleted > 0 {
		x.rebuildBuckets()
		x.version++
	}
	return deleted
}

func (x *WindowIndex) rebuildBuckets() {
	x.buckets = make(map[int64]map[string]struct{})
	for id, in := range x.intervals {
		for bucket := x.bucket(in.Start); bucket <= x.bucket(in.End.Add(-time.Nanosecond)); bucket++ {
			if x.buckets[bucket] == nil {
				x.buckets[bucket] = make(map[string]struct{})
			}
			x.buckets[bucket][id] = struct{}{}
		}
	}
}

type IndexStats struct {
	Version    uint64        `json:"version"`
	Buckets    int           `json:"buckets"`
	Intervals  int           `json:"intervals"`
	Instances  int           `json:"instances"`
	BucketSize time.Duration `json:"bucket_size"`
}

func (x *WindowIndex) Stats() IndexStats {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return IndexStats{Version: x.version, Buckets: len(x.buckets), Intervals: len(x.intervals), Instances: len(x.instances), BucketSize: x.bucketSize}
}
