package delta

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"metricferry/identity"
	"metricferry/sampler"
)

type Engine struct {
	mu        sync.Mutex
	policy    Policy
	frontiers map[identity.InstanceKey]Frontier
	decisions map[string]Decision
	version   uint64
	now       func() time.Time
}

func NewEngine(policy Policy) *Engine {
	if policy.MaxClockUncertainty <= 0 || policy.MaxGap <= 0 || policy.MaxCPUCores <= 0 {
		policy = DefaultPolicy()
	}
	return &Engine{
		policy:    policy,
		frontiers: make(map[identity.InstanceKey]Frontier),
		decisions: make(map[string]Decision),
		now:       func() time.Time { return time.Now().UTC() },
	}
}

func (e *Engine) Apply(sample sampler.Sample) Decision {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := sample.Validate(); err != nil {
		return Decision{Endpoint: sample, Reason: ClockUncertain, Detail: err.Error()}
	}
	frontier, exists := e.frontiers[sample.Instance]
	if !exists {
		e.version++
		e.frontiers[sample.Instance] = Frontier{Instance: sample.Instance, Sample: sample, Version: e.version}
		return Decision{Endpoint: sample, Accepted: false, Advanced: true, Detail: "first endpoint establishes frontier"}
	}
	first := frontier.Sample
	id := intervalID(first, sample)
	if prior, ok := e.decisions[id]; ok {
		prior.Reason = DuplicateEndpoint
		prior.Detail = "interval endpoints were already decided"
		return prior
	}
	decision := e.decide(first, sample)
	decision.Endpoint = sample
	if decision.Advanced {
		e.version++
		e.frontiers[sample.Instance] = Frontier{Instance: sample.Instance, Sample: sample, Version: e.version}
	}
	e.decisions[id] = decision
	return decision
}

func (e *Engine) decide(first, second sampler.Sample) Decision {
	if first.Instance != second.Instance {
		return Decision{Reason: GenerationChanged, Detail: "sample endpoints belong to different generations"}
	}
	if second.ClusterTime.Equal(first.ClusterTime) || second.ClusterTime.Before(first.ClusterTime) {
		return Decision{Reason: ClockReversed, Advanced: second.Raw.Sequence > first.Raw.Sequence, Detail: "cluster clock did not advance"}
	}
	if second.Raw.Sequence <= first.Raw.Sequence {
		return Decision{Reason: DuplicateEndpoint, Detail: "sequence did not advance"}
	}
	if e.policy.RequireConsecutive && second.Raw.Sequence != first.Raw.Sequence+1 {
		return Decision{Reason: SequenceGap, Advanced: true, Detail: fmt.Sprintf("sequence jumped from %d to %d", first.Raw.Sequence, second.Raw.Sequence)}
	}
	duration := second.ClusterTime.Sub(first.ClusterTime)
	if duration > e.policy.MaxGap {
		return Decision{Reason: SequenceGap, Advanced: true, Detail: fmt.Sprintf("sample gap %s exceeds %s", duration, e.policy.MaxGap)}
	}
	uncertainty := first.Uncertainty + second.Uncertainty
	if uncertainty > e.policy.MaxClockUncertainty || uncertainty*2 >= duration {
		return Decision{Reason: ClockUncertain, Advanced: true, Detail: "combined clock uncertainty consumes interval"}
	}
	if second.Raw.CPUUsageNanos < first.Raw.CPUUsageNanos {
		return Decision{Reason: CounterReset, Advanced: true, Detail: "cumulative cpu counter decreased"}
	}
	cpuDelta := second.Raw.CPUUsageNanos - first.Raw.CPUUsageNanos
	cores := float64(cpuDelta) / float64(duration.Nanoseconds())
	if cores > e.policy.MaxCPUCores {
		return Decision{Reason: RateImpossible, Advanced: true, Detail: fmt.Sprintf("cpu rate %.3f exceeds configured bound", cores)}
	}
	peak := first.Raw.MemoryBytes
	if second.Raw.MemoryBytes > peak {
		peak = second.Raw.MemoryBytes
	}
	oomDelta := uint64(0)
	if second.Raw.OOMEvents >= first.Raw.OOMEvents {
		oomDelta = second.Raw.OOMEvents - first.Raw.OOMEvents
	}
	interval := &Interval{
		ID: intervalID(first, second), Instance: first.Instance, Workload: second.Workload,
		Start: first.ClusterTime, End: second.ClusterTime,
		StartSequence: first.Raw.Sequence, EndSequence: second.Raw.Sequence,
		CPUStartNanos: first.Raw.CPUUsageNanos, CPUEndNanos: second.Raw.CPUUsageNanos,
		CPUDeltaNanos: cpuDelta, WallNanos: duration.Nanoseconds(), CPUCores: cores,
		MemoryStartBytes: first.Raw.MemoryBytes, MemoryEndBytes: second.Raw.MemoryBytes, MemoryPeakBytes: peak,
		OOMDelta: oomDelta, Uncertainty: uncertainty, Reliability: Reliable,
		IdentityVersion: second.IdentityVer, CalibrationVer: second.CalibrationVer, CreatedAt: e.now(),
	}
	return Decision{Interval: interval, Accepted: true, Advanced: true, Reason: Reliable}
}

func (e *Engine) ApplySorted(samples []sampler.Sample) []Decision {
	copySamples := append([]sampler.Sample(nil), samples...)
	sort.SliceStable(copySamples, func(i, j int) bool {
		if copySamples[i].Instance != copySamples[j].Instance {
			return copySamples[i].Instance.String() < copySamples[j].Instance.String()
		}
		if !copySamples[i].ClusterTime.Equal(copySamples[j].ClusterTime) {
			return copySamples[i].ClusterTime.Before(copySamples[j].ClusterTime)
		}
		return copySamples[i].Raw.Sequence < copySamples[j].Raw.Sequence
	})
	result := make([]Decision, 0, len(copySamples))
	for _, sample := range copySamples {
		result = append(result, e.Apply(sample))
	}
	return result
}

func (e *Engine) Frontiers() []Frontier {
	e.mu.Lock()
	defer e.mu.Unlock()
	result := make([]Frontier, 0, len(e.frontiers))
	for _, frontier := range e.frontiers {
		result = append(result, frontier)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Instance.String() < result[j].Instance.String() })
	return result
}

func (e *Engine) RestoreFrontiers(frontiers []Frontier) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, frontier := range frontiers {
		if err := frontier.Sample.Validate(); err != nil {
			return fmt.Errorf("restore frontier %s: %w", frontier.Instance, err)
		}
		current, ok := e.frontiers[frontier.Instance]
		if !ok || current.Sample.Raw.Sequence < frontier.Sample.Raw.Sequence {
			e.frontiers[frontier.Instance] = frontier
			if frontier.Version > e.version {
				e.version = frontier.Version
			}
		}
	}
	return nil
}

func (e *Engine) ResetInstance(key identity.InstanceKey) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.frontiers, key)
}

func (e *Engine) Policy() Policy { return e.policy }
