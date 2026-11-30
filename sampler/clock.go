package sampler

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
)

type ClockAnchor struct {
	Node        string        `json:"node"`
	Epoch       uint64        `json:"epoch"`
	NodeTime    time.Time     `json:"node_time"`
	ClusterTime time.Time     `json:"cluster_time"`
	Uncertainty time.Duration `json:"uncertainty"`
	ObservedAt  time.Time     `json:"observed_at"`
	Source      string        `json:"source"`
}

func (a ClockAnchor) Validate() error {
	if a.Node == "" || a.Epoch == 0 {
		return errors.New("clock anchor node and epoch are required")
	}
	if a.NodeTime.IsZero() || a.ClusterTime.IsZero() {
		return errors.New("clock anchor times are required")
	}
	if a.Uncertainty < 0 {
		return errors.New("clock uncertainty cannot be negative")
	}
	return nil
}

type CalibratedTime struct {
	Time        time.Time     `json:"time"`
	Uncertainty time.Duration `json:"uncertainty"`
	Version     uint64        `json:"version"`
	Epoch       uint64        `json:"epoch"`
}

type ClockSet struct {
	mu             sync.RWMutex
	version        uint64
	maxDriftPPM    float64
	maxExtrapolate time.Duration
	anchors        map[string][]ClockAnchor
}

func NewClockSet(maxDriftPPM float64, maxExtrapolate time.Duration) *ClockSet {
	if maxDriftPPM <= 0 || !finite(maxDriftPPM) {
		maxDriftPPM = 250
	}
	if maxExtrapolate <= 0 {
		maxExtrapolate = 2 * time.Minute
	}
	return &ClockSet{maxDriftPPM: maxDriftPPM, maxExtrapolate: maxExtrapolate, anchors: make(map[string][]ClockAnchor)}
}

func (c *ClockSet) Add(anchor ClockAnchor) (uint64, error) {
	if err := anchor.Validate(); err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	list := c.anchors[anchor.Node]
	for _, existing := range list {
		if existing.Epoch == anchor.Epoch {
			if existing.NodeTime.Equal(anchor.NodeTime) && existing.ClusterTime.Equal(anchor.ClusterTime) && existing.Uncertainty == anchor.Uncertainty {
				return c.version, nil
			}
			return 0, fmt.Errorf("clock epoch %d for %s conflicts", anchor.Epoch, anchor.Node)
		}
	}
	c.version++
	c.anchors[anchor.Node] = append(list, anchor)
	sort.Slice(c.anchors[anchor.Node], func(i, j int) bool {
		return c.anchors[anchor.Node][i].NodeTime.Before(c.anchors[anchor.Node][j].NodeTime)
	})
	return c.version, nil
}

func (c *ClockSet) Convert(node string, epoch uint64, nodeTime time.Time) (CalibratedTime, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	list := c.anchors[node]
	if len(list) == 0 {
		return CalibratedTime{}, fmt.Errorf("no clock anchors for node %s", node)
	}
	var exact *ClockAnchor
	for i := range list {
		if list[i].Epoch == epoch {
			exact = &list[i]
			break
		}
	}
	if exact == nil && epoch != 0 {
		return CalibratedTime{}, fmt.Errorf("clock epoch %d is unknown for node %s", epoch, node)
	}
	if exact != nil {
		delta := nodeTime.Sub(exact.NodeTime)
		if absDuration(delta) > c.maxExtrapolate {
			return CalibratedTime{}, fmt.Errorf("clock sample is %s from epoch anchor", delta)
		}
		uncertainty := exact.Uncertainty + driftUncertainty(delta, c.maxDriftPPM)
		return CalibratedTime{Time: exact.ClusterTime.Add(delta), Uncertainty: uncertainty, Version: c.version, Epoch: exact.Epoch}, nil
	}
	left, right := surrounding(list, nodeTime)
	if left != nil && right != nil && left.Epoch != right.Epoch {
		span := right.NodeTime.Sub(left.NodeTime)
		if span <= 0 {
			return CalibratedTime{}, errors.New("clock anchors are not monotonic")
		}
		fraction := float64(nodeTime.Sub(left.NodeTime)) / float64(span)
		clusterSpan := right.ClusterTime.Sub(left.ClusterTime)
		mapped := left.ClusterTime.Add(time.Duration(fraction * float64(clusterSpan)))
		uncertainty := maxDuration(left.Uncertainty, right.Uncertainty) + driftUncertainty(span, c.maxDriftPPM)
		return CalibratedTime{Time: mapped, Uncertainty: uncertainty, Version: c.version, Epoch: right.Epoch}, nil
	}
	anchor := left
	if anchor == nil {
		anchor = right
	}
	delta := nodeTime.Sub(anchor.NodeTime)
	if absDuration(delta) > c.maxExtrapolate {
		return CalibratedTime{}, fmt.Errorf("clock sample cannot be extrapolated by %s", delta)
	}
	return CalibratedTime{
		Time:        anchor.ClusterTime.Add(delta),
		Uncertainty: anchor.Uncertainty + driftUncertainty(delta, c.maxDriftPPM),
		Version:     c.version,
		Epoch:       anchor.Epoch,
	}, nil
}

func surrounding(list []ClockAnchor, at time.Time) (*ClockAnchor, *ClockAnchor) {
	idx := sort.Search(len(list), func(i int) bool { return !list[i].NodeTime.Before(at) })
	if idx < len(list) && list[idx].NodeTime.Equal(at) {
		return &list[idx], &list[idx]
	}
	var left, right *ClockAnchor
	if idx > 0 {
		left = &list[idx-1]
	}
	if idx < len(list) {
		right = &list[idx]
	}
	return left, right
}

func driftUncertainty(delta time.Duration, ppm float64) time.Duration {
	return time.Duration(math.Ceil(float64(absDuration(delta)) * ppm / 1_000_000))
}

func absDuration(v time.Duration) time.Duration {
	if v < 0 {
		return -v
	}
	return v
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

func (c *ClockSet) Anchors() []ClockAnchor {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var result []ClockAnchor
	for _, list := range c.anchors {
		result = append(result, list...)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Node != result[j].Node {
			return result[i].Node < result[j].Node
		}
		return result[i].NodeTime.Before(result[j].NodeTime)
	})
	return result
}
