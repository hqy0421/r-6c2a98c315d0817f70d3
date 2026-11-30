package sampler

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"metricferry/identity"
)

type BatchFrontier struct {
	Node         string    `json:"node"`
	LastSequence uint64    `json:"last_sequence"`
	LastBatch    string    `json:"last_batch"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type Receiver struct {
	mu         sync.Mutex
	registry   *identity.Registry
	clocks     *ClockSet
	frontiers  map[string]BatchFrontier
	seen       map[string]struct{}
	quarantine []Rejected
	maxSeen    int
	now        func() time.Time
}

func NewReceiver(registry *identity.Registry, clocks *ClockSet) *Receiver {
	return &Receiver{
		registry:  registry,
		clocks:    clocks,
		frontiers: make(map[string]BatchFrontier),
		seen:      make(map[string]struct{}),
		maxSeen:   100_000,
		now:       func() time.Time { return time.Now().UTC() },
	}
}

func (r *Receiver) Ingest(batch Batch) BatchResult {
	result := BatchResult{Node: batch.Node, BatchID: batch.ID}
	if err := batch.Validate(); err != nil {
		result.Rejected = append(result.Rejected, Rejected{Reason: RejectInvalid, Detail: err.Error()})
		return result
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	samples := append([]RawSample(nil), batch.Samples...)
	sort.Slice(samples, func(i, j int) bool { return samples[i].Sequence < samples[j].Sequence })
	frontier := r.frontiers[batch.Node]
	if frontier.LastSequence > 0 && batch.FirstSeq > frontier.LastSequence+1 {
		result.GapStart = frontier.LastSequence + 1
		result.GapEnd = batch.FirstSeq - 1
	}
	for _, raw := range samples {
		id := fmt.Sprintf("%s/%s/%d", raw.Node, raw.BatchID, raw.Sequence)
		if _, exists := r.seen[id]; exists {
			result.Duplicate++
			result.Rejected = append(result.Rejected, Rejected{Raw: raw, Reason: RejectDuplicate, Detail: "sample id was already accepted"})
			continue
		}
		if raw.Sequence <= frontier.LastSequence && raw.BatchID == frontier.LastBatch {
			result.Rejected = append(result.Rejected, Rejected{Raw: raw, Reason: RejectStaleSequence, Detail: "sequence is at or behind committed frontier"})
			continue
		}
		calibrated, err := r.clocks.Convert(raw.Node, raw.ClockAnchorEpoch, raw.ObservedAt)
		if err != nil {
			rejected := Rejected{Raw: raw, Reason: RejectClock, Detail: err.Error(), QuarantinedAt: r.now()}
			result.Rejected = append(result.Rejected, rejected)
			r.quarantine = append(r.quarantine, rejected)
			continue
		}
		resolved := r.registry.ResolveWithUncertainty(raw.Node, raw.CgroupID, calibrated.Time, calibrated.Uncertainty)
		if resolved.State != identity.Resolved {
			// The sample is never attributed to whichever generation currently
			// owns the cgroup: a late sample from a finished Pod stays
			// quarantined with every intersecting generation attached as a
			// candidate until its exact generation can be adjudicated.
			rejected := Rejected{
				Raw: raw, Reason: RejectIdentity, State: resolved.State, Detail: resolved.Reason,
				Candidates: append([]identity.InstanceKey(nil), resolved.Candidates...),
				ObservedAt: calibrated.Time, QuarantinedAt: r.now(),
			}
			result.Rejected = append(result.Rejected, rejected)
			r.quarantine = append(r.quarantine, rejected)
			continue
		}
		sample := Sample{
			Raw:            raw,
			Instance:       resolved.Instance.Key,
			Workload:       resolved.Instance.Workload,
			ClusterTime:    calibrated.Time,
			Uncertainty:    calibrated.Uncertainty,
			IdentityVer:    resolved.Instance.Version,
			CalibrationVer: calibrated.Version,
			IngestedAt:     r.now(),
		}
		result.Accepted = append(result.Accepted, sample)
		r.seen[id] = struct{}{}
		if result.FirstAccepted == 0 {
			result.FirstAccepted = raw.Sequence
		}
		result.LastAccepted = raw.Sequence
		if raw.Sequence > frontier.LastSequence {
			frontier.LastSequence = raw.Sequence
			frontier.LastBatch = raw.BatchID
			frontier.UpdatedAt = r.now()
		}
	}
	result.Complete = batch.Final && result.GapStart == 0 && len(result.Rejected)-result.Duplicate == 0
	r.frontiers[batch.Node] = frontier
	if len(r.seen) > r.maxSeen {
		r.compactSeen()
	}
	return result
}

func (r *Receiver) compactSeen() {
	// Frontier checks remain authoritative after old exact ids are forgotten.
	// Retain a bounded arbitrary half; ids are only a fast duplicate path.
	target := r.maxSeen / 2
	for id := range r.seen {
		if len(r.seen) <= target {
			break
		}
		delete(r.seen, id)
	}
}

func (r *Receiver) ReplayQuarantine() BatchResult {
	r.mu.Lock()
	pending := append([]Rejected(nil), r.quarantine...)
	r.quarantine = nil
	r.mu.Unlock()
	result := BatchResult{BatchID: "quarantine-replay"}
	for _, item := range pending {
		calibrated, err := r.clocks.Convert(item.Raw.Node, item.Raw.ClockAnchorEpoch, item.Raw.ObservedAt)
		if err != nil {
			item.Detail = err.Error()
			item.QuarantinedAt = r.now()
			result.Rejected = append(result.Rejected, item)
			continue
		}
		resolved := r.registry.ResolveWithUncertainty(item.Raw.Node, item.Raw.CgroupID, calibrated.Time, calibrated.Uncertainty)
		if resolved.State != identity.Resolved {
			item.Detail = resolved.Reason
			item.State = resolved.State
			item.Candidates = append([]identity.InstanceKey(nil), resolved.Candidates...)
			item.ObservedAt = calibrated.Time
			item.QuarantinedAt = r.now()
			result.Rejected = append(result.Rejected, item)
			continue
		}
		result.Accepted = append(result.Accepted, Sample{
			Raw: item.Raw, Instance: resolved.Instance.Key, Workload: resolved.Instance.Workload,
			ClusterTime: calibrated.Time, Uncertainty: calibrated.Uncertainty,
			IdentityVer: resolved.Instance.Version, CalibrationVer: calibrated.Version,
			IngestedAt: r.now(), Replay: true,
		})
	}
	r.mu.Lock()
	r.quarantine = append(r.quarantine, result.Rejected...)
	r.mu.Unlock()
	return result
}

func (r *Receiver) Frontiers() []BatchFrontier {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]BatchFrontier, 0, len(r.frontiers))
	for _, frontier := range r.frontiers {
		result = append(result, frontier)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Node < result[j].Node })
	return result
}

func (r *Receiver) RestoreFrontiers(frontiers []BatchFrontier) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, frontier := range frontiers {
		current := r.frontiers[frontier.Node]
		if frontier.LastSequence > current.LastSequence {
			r.frontiers[frontier.Node] = frontier
		}
	}
}

func (r *Receiver) Quarantine() []Rejected {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Rejected(nil), r.quarantine...)
}

// QuarantineSummary groups isolated samples by adjudication state so the
// diagnostic endpoint can show, without dumping every raw sample, how many
// late, ambiguous, before-lifetime and unknown-cgroup samples are held.
func (r *Receiver) QuarantineSummary() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	summary := map[string]int{}
	for _, item := range r.quarantine {
		state := string(item.State)
		if state == "" {
			state = string(item.Reason)
		}
		summary[state]++
	}
	return summary
}

// RestoreQuarantine reloads samples isolated before the last checkpoint.
// Restored items stay isolated: recovery never re-attributes them by name.
func (r *Receiver) RestoreQuarantine(items []Rejected) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.quarantine = append([]Rejected(nil), items...)
}
