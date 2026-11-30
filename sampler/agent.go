package sampler

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

type Target struct {
	Node         string            `json:"node"`
	CgroupID     uint64            `json:"cgroup_id"`
	RelativePath string            `json:"relative_path"`
	AnchorEpoch  uint64            `json:"anchor_epoch"`
	Every        time.Duration     `json:"every"`
	Labels       map[string]string `json:"labels,omitempty"`
}

func (t Target) Validate() error {
	if t.Node == "" || t.CgroupID == 0 || t.RelativePath == "" {
		return errors.New("target node, cgroup id and relative path are required")
	}
	if t.AnchorEpoch == 0 {
		return errors.New("target clock anchor epoch is required")
	}
	if t.Every <= 0 {
		return errors.New("target interval must be positive")
	}
	return nil
}

type AgentConfig struct {
	Node         string        `json:"node"`
	BatchPrefix  string        `json:"batch_prefix"`
	FlushEvery   time.Duration `json:"flush_every"`
	MaxBatch     int           `json:"max_batch"`
	AgentVersion string        `json:"agent_version"`
	Targets      []Target      `json:"targets"`
}

func (c AgentConfig) Validate() error {
	if c.Node == "" || c.BatchPrefix == "" {
		return errors.New("agent node and batch prefix are required")
	}
	if c.FlushEvery <= 0 || c.MaxBatch <= 0 {
		return errors.New("agent flush interval and max batch must be positive")
	}
	seen := make(map[uint64]struct{}, len(c.Targets))
	for _, target := range c.Targets {
		if err := target.Validate(); err != nil {
			return err
		}
		if target.Node != c.Node {
			return errors.New("all targets must belong to the configured node")
		}
		if _, exists := seen[target.CgroupID]; exists {
			return fmt.Errorf("duplicate cgroup target %d", target.CgroupID)
		}
		seen[target.CgroupID] = struct{}{}
	}
	return nil
}

type BatchSink interface {
	Send(context.Context, Batch) error
}

type AgentEvent struct {
	At       time.Time `json:"at"`
	Target   Target    `json:"target"`
	Sequence uint64    `json:"sequence"`
	State    string    `json:"state"`
	Detail   string    `json:"detail,omitempty"`
}

type Agent struct {
	mu       sync.Mutex
	config   AgentConfig
	reader   CgroupReader
	sink     BatchSink
	sequence uint64
	batchNo  uint64
	pending  []RawSample
	events   []AgentEvent
	now      func() time.Time
}

func NewAgent(config AgentConfig, reader CgroupReader, sink BatchSink) (*Agent, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if sink == nil {
		return nil, errors.New("batch sink is required")
	}
	sort.Slice(config.Targets, func(i, j int) bool { return config.Targets[i].CgroupID < config.Targets[j].CgroupID })
	return &Agent{config: config, reader: reader, sink: sink, now: func() time.Time { return time.Now().UTC() }}, nil
}

func (a *Agent) Sample(target Target) (RawSample, error) {
	reading, err := a.reader.Read(target.RelativePath)
	a.mu.Lock()
	defer a.mu.Unlock()
	if err != nil {
		a.events = append(a.events, AgentEvent{At: a.now(), Target: target, State: "read_failed", Detail: err.Error()})
		return RawSample{}, err
	}
	a.sequence++
	sample := RawSample{
		Node: a.config.Node, CgroupID: target.CgroupID,
		ObservedAt: reading.ObservedAt, ReceivedAt: a.now(),
		CPUUsageNanos: reading.CPUUsageNanos, MemoryBytes: reading.MemoryBytes,
		WorkingSetBytes: reading.WorkingSetBytes, OOMEvents: reading.OOMEvents,
		Sequence: a.sequence, AgentVersion: a.config.AgentVersion,
		ClockAnchorEpoch: target.AnchorEpoch,
	}
	a.pending = append(a.pending, sample)
	a.events = append(a.events, AgentEvent{At: a.now(), Target: target, Sequence: a.sequence, State: "sampled"})
	return sample, nil
}

func (a *Agent) Flush(ctx context.Context, final bool) (Batch, error) {
	a.mu.Lock()
	if len(a.pending) == 0 {
		a.mu.Unlock()
		return Batch{}, nil
	}
	a.batchNo++
	id := fmt.Sprintf("%s-%020d", a.config.BatchPrefix, a.batchNo)
	samples := append([]RawSample(nil), a.pending...)
	first := samples[0].Sequence
	last := samples[len(samples)-1].Sequence
	for i := range samples {
		samples[i].BatchID = id
	}
	batch := Batch{Node: a.config.Node, ID: id, FirstSeq: first, LastSeq: last, Samples: samples, Final: final, CreatedAt: a.now()}
	a.mu.Unlock()
	if err := a.sink.Send(ctx, batch); err != nil {
		a.mu.Lock()
		a.events = append(a.events, AgentEvent{At: a.now(), Sequence: last, State: "flush_failed", Detail: err.Error()})
		a.mu.Unlock()
		return batch, err
	}
	a.mu.Lock()
	if len(a.pending) >= len(samples) && a.pending[len(samples)-1].Sequence == last {
		a.pending = append([]RawSample(nil), a.pending[len(samples):]...)
	}
	a.events = append(a.events, AgentEvent{At: a.now(), Sequence: last, State: "flushed", Detail: id})
	a.mu.Unlock()
	return batch, nil
}

func (a *Agent) Run(ctx context.Context) error {
	if len(a.config.Targets) == 0 {
		return errors.New("agent has no targets")
	}
	type tick struct {
		index int
		at    time.Time
	}
	ticks := make(chan tick, len(a.config.Targets)*2)
	var wg sync.WaitGroup
	for i, target := range a.config.Targets {
		wg.Add(1)
		go func(index int, every time.Duration) {
			defer wg.Done()
			ticker := time.NewTicker(every)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case at := <-ticker.C:
					select {
					case ticks <- tick{index: index, at: at}:
					case <-ctx.Done():
						return
					}
				}
			}
		}(i, target.Every)
	}
	flush := time.NewTicker(a.config.FlushEvery)
	defer flush.Stop()
	defer func() { wg.Wait() }()
	for {
		select {
		case <-ctx.Done():
			_, err := a.Flush(context.Background(), true)
			return err
		case item := <-ticks:
			target := a.config.Targets[item.index]
			_, _ = a.Sample(target)
			a.mu.Lock()
			count := len(a.pending)
			a.mu.Unlock()
			if count >= a.config.MaxBatch {
				_, _ = a.Flush(ctx, false)
			}
		case <-flush.C:
			_, _ = a.Flush(ctx, false)
		}
	}
}

func (a *Agent) Events() []AgentEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]AgentEvent(nil), a.events...)
}

func (a *Agent) Restore(sequence, batchNo uint64, pending []RawSample) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, sample := range pending {
		if sample.Sequence == 0 || sample.Sequence > sequence {
			return errors.New("pending sample exceeds restored frontier")
		}
	}
	a.sequence, a.batchNo = sequence, batchNo
	a.pending = append([]RawSample(nil), pending...)
	return nil
}
