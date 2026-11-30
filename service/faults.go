package service

import (
	"errors"
	"fmt"
	"sync"
)

var ErrInjected = errors.New("metricferry injected fault")

type FaultController struct {
	mu    sync.Mutex
	armed map[string]int
	hits  map[string]int
}

func NewFaultController() *FaultController {
	return &FaultController{armed: make(map[string]int), hits: make(map[string]int)}
}

func (f *FaultController) Arm(point string, after int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if after < 1 {
		after = 1
	}
	f.armed[point] = after
	f.hits[point] = 0
}

func (f *FaultController) Clear(point string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.armed, point)
	delete(f.hits, point)
}

func (f *FaultController) Hit(point string) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	limit, ok := f.armed[point]
	if !ok {
		return nil
	}
	f.hits[point]++
	if f.hits[point] >= limit {
		delete(f.armed, point)
		return fmt.Errorf("%w at %s after %d hits", ErrInjected, point, f.hits[point])
	}
	return nil
}

func (f *FaultController) Snapshot() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	result := make(map[string]int, len(f.armed))
	for key, value := range f.armed {
		result[key] = value - f.hits[key]
	}
	return result
}

const (
	FaultAfterLogAppend       = "after_log_append"
	FaultBeforeDeltaApply     = "before_delta_apply"
	FaultAfterAggregateApply  = "after_aggregate_apply"
	FaultBeforeCheckpointSave = "before_checkpoint_save"
)
