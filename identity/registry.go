package identity

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

var (
	ErrInstanceConflict = errors.New("instance identity conflicts with existing lifetime")
	ErrStaleVersion     = errors.New("ownership version is stale")
	ErrInstanceMissing  = errors.New("instance is not registered")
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

func sameIdentity(a, b Instance) bool {
	return a.Key == b.Key && a.Name == b.Name && a.StartedAt.Equal(b.StartedAt) &&
		a.Workload == b.Workload
}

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
	r.mu.Lock()
	defer r.mu.Unlock()
	in, ok := r.byKey[key]
	if !ok {
		return OwnershipChange{}, ErrInstanceMissing
	}
	if expectedVersion != 0 && in.Version != expectedVersion {
		return OwnershipChange{}, ErrStaleVersion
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
	r.mu.RLock()
	defer r.mu.RUnlock()
	keys := r.byCgroup[cgroupIndex(node, cgroupID)]
	if len(keys) == 0 {
		return Resolution{State: UnknownCgroup, Reason: "no registered lifetime for node and cgroup id"}
	}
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
	first := r.byKey[keys[0]]
	last := r.byKey[keys[len(keys)-1]]
	if observed.Before(first.StartedAt) {
		return Resolution{State: BeforeLifetime, Candidates: []InstanceKey{first.Key}, Reason: "sample precedes first registered lifetime"}
	}
	return Resolution{State: AfterLifetime, Candidates: []InstanceKey{last.Key}, Reason: "sample falls outside all registered lifetimes"}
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
		if at.IsZero() || in.Contains(at) || (in.FinishedAt != nil && at.Equal(*in.FinishedAt)) {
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

func (r *Registry) Restore(snapshot Snapshot) error {
	staged := NewRegistry()
	for _, in := range snapshot.Instances {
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
