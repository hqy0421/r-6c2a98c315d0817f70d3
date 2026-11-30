package aggregate

import (
	"sort"
	"time"

	"metricferry/delta"
)

type span struct {
	start time.Time
	end   time.Time
}

func unionDuration(intervals []delta.Interval, start, end time.Time) (time.Duration, []Gap) {
	spans := make([]span, 0, len(intervals))
	for _, interval := range intervals {
		clipped, ok := delta.Clip(interval, start, end)
		if ok && interval.Reliability == delta.Reliable {
			spans = append(spans, span{start: clipped.Start, end: clipped.End})
		}
	}
	if len(spans) == 0 {
		return 0, []Gap{{Start: start, End: end, Reason: "no reliable interval"}}
	}
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].start.Equal(spans[j].start) {
			return spans[i].end.Before(spans[j].end)
		}
		return spans[i].start.Before(spans[j].start)
	})
	merged := make([]span, 0, len(spans))
	for _, current := range spans {
		if len(merged) == 0 || current.start.After(merged[len(merged)-1].end) {
			merged = append(merged, current)
			continue
		}
		if current.end.After(merged[len(merged)-1].end) {
			merged[len(merged)-1].end = current.end
		}
	}
	var total time.Duration
	var gaps []Gap
	cursor := start
	for _, current := range merged {
		if current.start.After(cursor) {
			gaps = append(gaps, Gap{Start: cursor, End: current.start, Reason: "missing reliable interval"})
		}
		total += current.end.Sub(current.start)
		if current.end.After(cursor) {
			cursor = current.end
		}
	}
	if cursor.Before(end) {
		gaps = append(gaps, Gap{Start: cursor, End: end, Reason: "missing reliable interval"})
	}
	return total, gaps
}

func overlapLifetime(start, end, instanceStart time.Time, instanceEnd *time.Time) time.Duration {
	left := start
	if instanceStart.After(left) {
		left = instanceStart
	}
	right := end
	if instanceEnd != nil && instanceEnd.Before(right) {
		right = *instanceEnd
	}
	if !right.After(left) {
		return 0
	}
	return right.Sub(left)
}
