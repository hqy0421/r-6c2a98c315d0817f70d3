package delta

import "time"

// Clip returns the contribution of an interval to a query window. CPU is
// distributed uniformly between cumulative endpoints; memory remains a
// snapshot and is therefore not prorated.
func Clip(interval Interval, start, end time.Time) (Interval, bool) {
	if !end.After(start) || !interval.End.After(start) || !end.After(interval.Start) {
		return Interval{}, false
	}
	clipped := interval
	if clipped.Start.Before(start) {
		clipped.Start = start
	}
	if clipped.End.After(end) {
		clipped.End = end
	}
	if !clipped.End.After(clipped.Start) {
		return Interval{}, false
	}
	original := interval.End.Sub(interval.Start)
	selected := clipped.End.Sub(clipped.Start)
	ratio := float64(selected) / float64(original)
	clipped.CPUDeltaNanos = uint64(float64(interval.CPUDeltaNanos) * ratio)
	clipped.WallNanos = selected.Nanoseconds()
	clipped.CPUCores = float64(clipped.CPUDeltaNanos) / float64(clipped.WallNanos)
	clipped.ID = interval.ID + "@clip"
	return clipped, true
}

func OverlapDuration(interval Interval, start, end time.Time) time.Duration {
	clipped, ok := Clip(interval, start, end)
	if !ok {
		return 0
	}
	return clipped.End.Sub(clipped.Start)
}
