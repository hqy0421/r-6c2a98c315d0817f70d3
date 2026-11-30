package identity

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrInstanceConflict  = errors.New("instance identity conflicts with existing lifetime")
	ErrStaleVersion      = errors.New("ownership version is stale")
	ErrInstanceMissing   = errors.New("instance is not registered")
	ErrGenerationRegress = errors.New("generation must be strictly increasing for a reused node and cgroup id")
	ErrWorkloadIdentity  = errors.New("workload identity is incomplete: pod uid and controller uid are authoritative, names are descriptive only")
)

type Registry struct {
	mu        sync.RWMutex
	version   uint64
	byKey     map[InstanceKey]Instance
	byCgroup  map[string][]InstanceKey
	byPod     map[string]map[InstanceKey]struct{}
	byControl map[string]map[InstanceKey]struct{}
	changes   []OwnershipChange
}

func NewRegistry() *Registry {
	return &Registry{
		byKey:     make(map[InstanceKey]Instance),
		byCgroup:  make(map[string][]InstanceKey),
		byPod:     make(map[string]map[InstanceKey]struct{}),
		byControl: make(map[string]map[InstanceKey]struct{}),
	}
}

func cgroupIndex(node string, id uint64) string {
	return fmt.Sprintf("%s/%d", node, id)
}

func (r *Registry) Register(in Instance) (Instance, bool, error) {
	if err := in.Validate(); err != nil {
		return Instance{}, false, err
	}
	if err := validateWorkloadIdentity(in.Workload); err != nil {
		return Instance{}, false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.byKey[in.Key]; ok {
		if !sameIdentity(existing, in) {
			return Instance{}, false, ErrInstanceConflict
		}
		return existing, false, nil
	}
	idx := cgroupIndex(in.Key.Node, in.Key.CgroupID)
	for _, key := range r.byCgroup[idx] {
		other := r.byKey[key]
		if key.Generation >= in.Key.Generation {
			return Instance{}, false, fmt.Errorf("%w: %s follows existing generation %d on %s", ErrGenerationRegress, in.Key, key.Generation, idx)
		}
		// Half-open lifetimes [start, finish): adjacent handoffs whose
		// successor starts exactly at the predecessor finish do not overlap,
		// so the boundary is owned by exactly one generation.
		if lifetimesOverlap(other, in) {
			return Instance{}, false, fmt.Errorf("%w: %s overlaps %s", ErrInstanceConflict, in.Key, other.Key)
		}
	}
	r.version++
	in.Version = r.version
	if in.Registered.IsZero() {
		in.Registered = time.Now().UTC()
	}
	r.byKey[in.Key] = in
	r.byCgroup[idx] = append(r.byCgroup[idx], in.Key)
	// Every earlier generation on this reused cgroup is superseded now that a
	// strictly newer concrete lifetime exists. The flag is diagnostic: the
	// (node, cgroup id, generation) key remains authoritative for old samples.
	for _, key := range r.byCgroup[idx] {
		if key == in.Key {
			continue
		}
		prev := r.byKey[key]
		if !prev.Superseded {
			prev.Superseded = true
			r.version++
			prev.Version = r.version
			r.byKey[key] = prev
		}
	}
	sort.Slice(r.byCgroup[idx], func(a, b int) bool {
		left := r.byKey[r.byCgroup[idx][a]]
		right := r.byKey[r.byCgroup[idx][b]]
		if left.StartedAt.Equal(right.StartedAt) {
			return left.Key.Generation < right.Key.Generation
		}
		return left.StartedAt.Before(right.StartedAt)
	})
	r.addIndexes(in)
	return in, true, nil
}

// validateWorkloadIdentity keeps UIDs authoritative across restarts and
// rolling rebuilds: an instance bound only by names can never be silently
// re-attributed after a cgroup id is reused. Controller UID is required
// because pod-scoped workloads still carry an owning controller; callers that
// genuinely have a standalone pod pass a generated stable pod-derived uid.
func validateWorkloadIdentity(ref WorkloadRef) error {
	if strings.TrimSpace(ref.PodUID) == "" || strings.TrimSpace(ref.ControllerUID) == "" {
		return ErrWorkloadIdentity
	}
	return nil
}

func sameIdentity(a, b Instance) bool {
	return a.Key == b.Key && a.Name == b.Name && a.StartedAt.Equal(b.StartedAt) &&
		a.Workload == b.Workload
}

// lifetimesOverlap treats both lifetimes as half-open intervals. A successor
// starting exactly at the predecessor finish is a clean handoff, not an
// overlap: the boundary moment belongs to the successor alone.
func lifetimesOverlap(a, b Instance) bool {
	aEnd := time.Unix(1<<62, 0)
	bEnd := aEnd
	if a.FinishedAt != nil {
		aEnd = *a.FinishedAt
	}
	if b.FinishedAt != nil {
		bEnd = *b.FinishedAt
	}
	return a.StartedAt.Before(bEnd) && b.StartedAt.Before(aEnd)
}

func (r *Registry) addIndexes(in Instance) {
	if r.byPod[in.Workload.PodUID] == nil {
		r.byPod[in.Workload.PodUID] = make(map[InstanceKey]struct{})
	}
	r.byPod[in.Workload.PodUID][in.Key] = struct{}{}
	if in.Workload.ControllerUID != "" {
		if r.byControl[in.Workload.ControllerUID] == nil {
			r.byControl[in.Workload.ControllerUID] = make(map[InstanceKey]struct{})
		}
		r.byControl[in.Workload.ControllerUID][in.Key] = struct{}{}
	}
}

func (r *Registry) removeIndexes(in Instance) {
	delete(r.byPod[in.Workload.PodUID], in.Key)
	if len(r.byPod[in.Workload.PodUID]) == 0 {
		delete(r.byPod, in.Workload.PodUID)
	}
	if in.Workload.ControllerUID != "" {
		delete(r.byControl[in.Workload.ControllerUID], in.Key)
		if len(r.byControl[in.Workload.ControllerUID]) == 0 {
			delete(r.byControl, in.Workload.ControllerUID)
		}
	}
}

func (r *Registry) Finish(key InstanceKey, at time.Time) (Instance, error) {
	if at.IsZero() {
		return Instance{}, errors.New("finish time is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	in, ok := r.byKey[key]
	if !ok {
		return Instance{}, ErrInstanceMissing
	}
	if !at.After(in.StartedAt) {
		return Instance{}, errors.New("finish must be after start")
	}
	if in.FinishedAt != nil {
		if in.FinishedAt.Equal(at) {
			return in, nil
		}
		return Instance{}, ErrInstanceConflict
	}
	r.version++
	in.FinishedAt = &at
	in.Version = r.version
	r.byKey[key] = in
	return in, nil
}

func (r *Registry) Rebind(key InstanceKey, next WorkloadRef, expectedVersion uint64, at time.Time) (OwnershipChange, error) {
	if err := next.Validate(); err != nil {
		return OwnershipChange{}, err
	}
	if err := validateWorkloadIdentity(next); err != nil {
		return OwnershipChange{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	in, ok := r.byKey[key]
	if !ok {
		return OwnershipChange{}, ErrInstanceMissing
	}
	if expectedVersion != 0 && in.Version != expectedVersion {
		return OwnershipChange{}, ErrStaleVersion
	}
	// A rebind must not erase the stable UIDs: reusing a cgroup for a new Pod
	// is expressed as a new generation via Register, never by rewriting the
	// UIDs of a running lifetime. Name-only changes (e.g. relabeling) remain
	// allowed because the authoritative UIDs stay fixed.
	if next.PodUID != in.Workload.PodUID || next.ControllerUID != in.Workload.ControllerUID {
		return OwnershipChange{}, fmt.Errorf("%w: instance %s cannot be re-bound from pod %s to pod %s; register a new generation instead", ErrInstanceConflict, key, in.Workload.PodUID, next.PodUID)
	}
	if in.Workload == next {
		return OwnershipChange{Instance: key, Previous: next, Current: next, Version: in.Version, ChangedAt: at}, nil
	}
	previous := in.Workload
	r.removeIndexes(in)
	r.version++
	in.Workload = next
	in.Version = r.version
	r.byKey[key] = in
	r.addIndexes(in)
	if at.IsZero() {
		at = time.Now().UTC()
	}
	change := OwnershipChange{Instance: key, Previous: previous, Current: next, Version: in.Version, ChangedAt: at}
	r.changes = append(r.changes, change)
	return change, nil
}

func (r *Registry) Get(key InstanceKey) (Instance, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	in, ok := r.byKey[key]
	return in, ok
}

func (r *Registry) Resolve(node string, cgroupID uint64, observed time.Time) Resolution {
	return r.ResolveWithUncertainty(node, cgroupID, observed, 0)
}

// ResolveWithUncertainty adjudicates ownership of one observed moment. The
// calibrated uncertainty defines a window [observed-u, observed+u]: when that
// window intersects more than one generation (or crosses an uncovered gap) the
// sample is ambiguous and is quarantined with every intersecting lifetime as
// a candidate instead of being guessed onto the current generation.
func (r *Registry) ResolveWithUncertainty(node string, cgroupID uint64, observed time.Time, uncertainty time.Duration) Resolution {
	r.mu.RLock()
	defer r.mu.RUnlock()
	keys := r.byCgroup[cgroupIndex(node, cgroupID)]
	if len(keys) == 0 {
		return Resolution{State: UnknownCgroup, Reason: "no registered lifetime for node and cgroup id"}
	}
	if uncertainty <= 0 {
		return r.resolvePoint(keys, observed)
	}
	// Uncertainty path: the calibrated window [observed-u, observed+u] must
	// intersect exactly one lifetime, and the observed point itself must lie
	// inside that lifetime. Anything else is a boundary-crossing sample that
	// cannot be adjudicated to one concrete generation.
	windowStart := observed.Add(-uncertainty)
	windowEnd := observed.Add(uncertainty)
	intersecting := make([]Instance, 0, len(keys))
	for _, key := range keys {
		in := r.byKey[key]
		start, end := in.Bounds(time.Unix(1<<62, 0))
		if start.Before(windowEnd) && windowStart.Before(end) {
			intersecting = append(intersecting, in)
		}
	}
	switch len(intersecting) {
	case 1:
		only := intersecting[0]
		if !only.Contains(observed) {
			return Resolution{
				State: Ambiguous, Candidates: []InstanceKey{only.Key},
				Reason: "observed time is outside every registered lifetime; uncertainty window only reaches one adjacent generation",
			}
		}
		copy := only
		return Resolution{State: Resolved, Instance: &copy}
	case 0:
		return r.resolvePoint(keys, observed)
	default:
		candidates := make([]InstanceKey, 0, len(intersecting))
		for _, in := range intersecting {
			candidates = append(candidates, in.Key)
		}
		sortKeys(candidates)
		return Resolution{State: Ambiguous, Candidates: candidates, Reason: "calibrated uncertainty window crosses a generation boundary"}
	}
}

// resolvePoint adjudicates a single instant under the half-open lifetime rule:
// a handoff boundary belongs exclusively to the successor generation.
func (r *Registry) resolvePoint(keys []InstanceKey, observed time.Time) Resolution {
	var matches []Instance
	for _, key := range keys {
		in := r.byKey[key]
		if in.Contains(observed) {
			matches = append(matches, in)
		}
	}
	if len(matches) == 1 {
		copy := matches[0]
		return Resolution{State: Resolved, Instance: &copy}
	}
	if len(matches) > 1 {
		candidates := make([]InstanceKey, 0, len(matches))
		for _, in := range matches {
			candidates = append(candidates, in.Key)
		}
		sortKeys(candidates)
		return Resolution{State: Ambiguous, Candidates: candidates, Reason: "multiple registered lifetimes contain sample time"}
	}
	return r.resolveOutsideWindows(keys, observed)
}

func (r *Registry) resolveOutsideWindows(keys []InstanceKey, observed time.Time) Resolution {
	first := r.byKey[keys[0]]
	last := r.byKey[keys[len(keys)-1]]
	if observed.Before(first.StartedAt) {
		return Resolution{State: BeforeLifetime, Candidates: []InstanceKey{first.Key}, Reason: "sample precedes first registered lifetime"}
	}
	// Late sample after every containing lifetime. Surface the last owning
	// generation and every successor started since, so a sample from a dead
	// Pod is never silently handed to the new Pod; the receiver keeps it
	// quarantined with the full adjacency evidence attached.
	candidates := []InstanceKey{last.Key}
	reason := "sample falls after the last registered lifetime"
	if last.FinishedAt != nil && !observed.Before(*last.FinishedAt) {
		for _, key := range keys {
			if key == last.Key {
				continue
			}
			other := r.byKey[key]
			if !other.StartedAt.Before(*last.FinishedAt) {
				candidates = append(candidates, key)
			}
		}
		if observed.Equal(*last.FinishedAt) {
			reason = "sample sits exactly on a generation handoff boundary"
		} else {
			reason = "late sample arrived after its owning generation ended"
		}
	}
	sortKeys(candidates)
	return Resolution{State: AfterLifetime, Candidates: candidates, Reason: reason}
}

// GenerationChain returns the ordered generation history for one reused cgroup
// id, including uncovered gaps and registered overlaps between adjacent
// lifetimes. It is the diagnostic backing for ownership disputes.
func (r *Registry) GenerationChain(node string, cgroupID uint64) (GenerationChain, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	keys := r.byCgroup[cgroupIndex(node, cgroupID)]
	if len(keys) == 0 {
		return GenerationChain{}, false
	}
	chain := GenerationChain{Node: node, CgroupID: cgroupID, Monotonic: true}
	ordered := make([]Instance, 0, len(keys))
	for _, key := range keys {
		ordered = append(ordered, r.byKey[key])
	}
	sort.Slice(ordered, func(a, b int) bool {
		if ordered[a].StartedAt.Equal(ordered[b].StartedAt) {
			return ordered[a].Key.Generation < ordered[b].Key.Generation
		}
		return ordered[a].StartedAt.Before(ordered[b].StartedAt)
	})
	var lastGeneration uint64
	for i, in := range ordered {
		if in.Key.Generation <= lastGeneration {
			chain.Monotonic = false
		}
		lastGeneration = in.Key.Generation
		link := GenerationLink{
			Node: node, CgroupID: cgroupID, Generation: in.Key.Generation, Instance: in.Key,
			PodUID: in.Workload.PodUID, Controller: in.Workload.ControllerUID,
			StartedAt: in.StartedAt, FinishedAt: in.FinishedAt, Open: in.FinishedAt == nil,
		}
		if i+1 < len(ordered) {
			next := ordered[i+1].Key
			link.Next = &next
			prev := in
			successor := ordered[i+1]
			if successor.Key.Generation <= in.Key.Generation {
				chain.Monotonic = false
			}
			switch {
			case lifetimesOverlap(prev, successor):
				from, to := prev.Key, successor.Key
				overlapEnd := successor.StartedAt
				if prev.FinishedAt != nil {
					overlapEnd = *prev.FinishedAt
				}
				chain.Overlaps = append(chain.Overlaps, BoundaryGap{From: &from, To: &to, Start: successor.StartedAt, End: overlapEnd, Reason: "adjacent generations overlap; samples in this window are ambiguous"})
			case prev.FinishedAt != nil && successor.StartedAt.After(*prev.FinishedAt):
				from, to := prev.Key, successor.Key
				chain.BoundaryGaps = append(chain.BoundaryGaps, BoundaryGap{From: &from, To: &to, Start: *prev.FinishedAt, End: successor.StartedAt, Reason: "no registered generation owns this gap; samples here are quarantined"})
			}
		}
		chain.Links = append(chain.Links, link)
	}
	return chain, true
}

// GenerationChains returns every cgroup id on a node that has been reused
// across more than one generation, plus single-generation chains when
// includeAll is set. Diagnostics call this without scanning workload names.
func (r *Registry) GenerationChains(node string, includeAll bool) []GenerationChain {
	r.mu.RLock()
	seen := make(map[uint64]struct{})
	ids := make([]uint64, 0)
	for _, keys := range r.byCgroup {
		for _, key := range keys {
			if key.Node != node {
				continue
			}
			if _, ok := seen[key.CgroupID]; ok {
				continue
			}
			seen[key.CgroupID] = struct{}{}
			ids = append(ids, key.CgroupID)
		}
	}
	r.mu.RUnlock()
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	chains := make([]GenerationChain, 0, len(ids))
	for _, id := range ids {
		chain, ok := r.GenerationChain(node, id)
		if !ok {
			continue
		}
		if includeAll || len(chain.Links) > 1 || len(chain.BoundaryGaps) > 0 || len(chain.Overlaps) > 0 || !chain.Monotonic {
			chains = append(chains, chain)
		}
	}
	return chains
}

func (r *Registry) Members(kind, uid string, at time.Time) []Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var set map[InstanceKey]struct{}
	switch kind {
	case "pod":
		set = r.byPod[uid]
	case "controller":
		set = r.byControl[uid]
	default:
		return nil
	}
	result := make([]Instance, 0, len(set))
	for key := range set {
		in := r.byKey[key]
		// Membership uses the same half-open [start, finish) rule as
		// attribution: a handoff boundary is counted for the successor only,
		// so per-member coverage never double counts the boundary instant.
		if at.IsZero() || in.Contains(at) {
			result = append(result, in)
		}
	}
	sort.Slice(result, func(a, b int) bool { return result[a].Key.String() < result[b].Key.String() })
	return result
}

func (r *Registry) Version() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.version
}

func (r *Registry) Snapshot() Snapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	instances := make([]Instance, 0, len(r.byKey))
	for _, in := range r.byKey {
		instances = append(instances, in)
	}
	sort.Slice(instances, func(a, b int) bool { return instances[a].Key.String() < instances[b].Key.String() })
	changes := append([]OwnershipChange(nil), r.changes...)
	return Snapshot{Version: r.version, CreatedAt: time.Now().UTC(), Instances: instances, Changes: changes}
}

// Restore rebuilds the registry exclusively from concrete (node, cgroup id,
// generation) keys and stable workload UIDs. Name fields are never used as
// join keys, so a reused cgroup id after a process restart cannot collapse two
// generations into one identity. Any generation regression, overlapping
// lifetime, or UID-less workload fails the whole restore rather than being
// silently attributed by name.
func (r *Registry) Restore(snapshot Snapshot) error {
	staged := NewRegistry()
	for _, in := range snapshot.Instances {
		if err := validateWorkloadIdentity(in.Workload); err != nil {
			return fmt.Errorf("restore %s: %w", in.Key, err)
		}
		if _, _, err := staged.Register(in); err != nil {
			return fmt.Errorf("restore %s: %w", in.Key, err)
		}
	}
	staged.version = snapshot.Version
	staged.changes = append([]OwnershipChange(nil), snapshot.Changes...)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.version = staged.version
	r.byKey = staged.byKey
	r.byCgroup = staged.byCgroup
	r.byPod = staged.byPod
	r.byControl = staged.byControl
	r.changes = staged.changes
	return nil
}
