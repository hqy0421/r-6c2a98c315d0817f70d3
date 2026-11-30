package identity

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// InstanceKey is the stable identity of one concrete cgroup lifetime. A
// container name is intentionally not part of the key because orchestrators
// routinely reuse names after a restart.
type InstanceKey struct {
	Node       string `json:"node"`
	CgroupID   uint64 `json:"cgroup_id"`
	Generation uint64 `json:"generation"`
}

func (k InstanceKey) String() string {
	return fmt.Sprintf("%s/%d/%d", k.Node, k.CgroupID, k.Generation)
}

func (k InstanceKey) Validate() error {
	if strings.TrimSpace(k.Node) == "" {
		return errors.New("instance node is required")
	}
	if k.CgroupID == 0 {
		return errors.New("cgroup id must be non-zero")
	}
	if k.Generation == 0 {
		return errors.New("generation must be non-zero")
	}
	return nil
}

// WorkloadRef binds an instance to Kubernetes-style stable identities.
// Names are retained for diagnostics while UIDs are authoritative.
type WorkloadRef struct {
	Namespace      string `json:"namespace"`
	PodUID         string `json:"pod_uid"`
	PodName        string `json:"pod_name"`
	ControllerUID  string `json:"controller_uid"`
	ControllerName string `json:"controller_name"`
	ContainerName  string `json:"container_name"`
}

func (w WorkloadRef) Validate() error {
	if strings.TrimSpace(w.PodUID) == "" {
		return errors.New("pod uid is required")
	}
	if strings.TrimSpace(w.ContainerName) == "" {
		return errors.New("container name is required")
	}
	if strings.TrimSpace(w.Namespace) == "" {
		return errors.New("namespace is required")
	}
	return nil
}

type Instance struct {
	Key        InstanceKey `json:"key"`
	Name       string      `json:"name"`
	StartedAt  time.Time   `json:"started_at"`
	FinishedAt *time.Time  `json:"finished_at,omitempty"`
	Workload   WorkloadRef `json:"workload"`
	Version    uint64      `json:"version"`
	Registered time.Time   `json:"registered_at"`
	Superseded bool        `json:"superseded"`
	Source     string      `json:"source"`
}

func (i Instance) Validate() error {
	if err := i.Key.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(i.Name) == "" {
		return errors.New("instance name is required")
	}
	if i.StartedAt.IsZero() {
		return errors.New("instance start time is required")
	}
	if i.FinishedAt != nil && !i.FinishedAt.After(i.StartedAt) {
		return errors.New("finish time must be after start time")
	}
	if err := i.Workload.Validate(); err != nil {
		return err
	}
	return nil
}

// Contains reports whether ts belongs to this concrete lifetime. Lifetimes on
// one cgroup are half-open [StartedAt, FinishedAt): a handoff boundary belongs
// exclusively to the successor generation, never to both instances.
func (i Instance) Contains(ts time.Time) bool {
	if ts.Before(i.StartedAt) {
		return false
	}
	return i.FinishedAt == nil || ts.Before(*i.FinishedAt)
}

// Bounds returns the half-open [start, end) interval of the lifetime. An open
// lifetime ends at the supplied openEnd sentinel.
func (i Instance) Bounds(openEnd time.Time) (time.Time, time.Time) {
	end := openEnd
	if i.FinishedAt != nil {
		end = *i.FinishedAt
	}
	return i.StartedAt, end
}

type ResolutionState string

const (
	Resolved       ResolutionState = "resolved"
	UnknownCgroup  ResolutionState = "unknown_cgroup"
	BeforeLifetime ResolutionState = "before_lifetime"
	AfterLifetime  ResolutionState = "after_lifetime"
	Ambiguous      ResolutionState = "ambiguous"
)

type Resolution struct {
	State      ResolutionState `json:"state"`
	Instance   *Instance       `json:"instance,omitempty"`
	Candidates []InstanceKey   `json:"candidates,omitempty"`
	Reason     string          `json:"reason,omitempty"`
}

// GenerationLink describes one handoff of a reused cgroup id between concrete
// generations. It is the evidence path used by diagnostics to explain why a
// sample was attributed to one Pod instead of its predecessor or successor.
type GenerationLink struct {
	Node       string       `json:"node"`
	CgroupID   uint64       `json:"cgroup_id"`
	Generation uint64       `json:"generation"`
	Instance   InstanceKey  `json:"instance"`
	PodUID     string       `json:"pod_uid"`
	Controller string       `json:"controller_uid"`
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt *time.Time   `json:"finished_at,omitempty"`
	Open       bool         `json:"open"`
	Next       *InstanceKey `json:"next_generation,omitempty"`
}

// GenerationChain is the ordered lifetime history of one (node, cgroup id)
// pair, including every boundary that the registry could not adjudicate.
type GenerationChain struct {
	Node         string           `json:"node"`
	CgroupID     uint64           `json:"cgroup_id"`
	Links        []GenerationLink `json:"generations"`
	Monotonic    bool             `json:"monotonic"`
	BoundaryGaps []BoundaryGap    `json:"boundary_gaps,omitempty"`
	Overlaps     []BoundaryGap    `json:"overlaps,omitempty"`
}

// BoundaryGap records a moment between two generations where attribution is
// not fully determined: either an uncovered gap (no lifetime owns the moment)
// or a registered overlap (more than one lifetime claims the moment).
type BoundaryGap struct {
	From   *InstanceKey `json:"from,omitempty"`
	To     *InstanceKey `json:"to,omitempty"`
	Start  time.Time    `json:"start"`
	End    time.Time    `json:"end"`
	Reason string       `json:"reason"`
}

func sortKeys(keys []InstanceKey) {
	sort.Slice(keys, func(a, b int) bool {
		if keys[a].Node != keys[b].Node {
			return keys[a].Node < keys[b].Node
		}
		if keys[a].CgroupID != keys[b].CgroupID {
			return keys[a].CgroupID < keys[b].CgroupID
		}
		return keys[a].Generation < keys[b].Generation
	})
}

type OwnershipChange struct {
	Instance  InstanceKey `json:"instance"`
	Previous  WorkloadRef `json:"previous"`
	Current   WorkloadRef `json:"current"`
	Version   uint64      `json:"version"`
	ChangedAt time.Time   `json:"changed_at"`
}

type Snapshot struct {
	Version   uint64            `json:"version"`
	CreatedAt time.Time         `json:"created_at"`
	Instances []Instance        `json:"instances"`
	Changes   []OwnershipChange `json:"ownership_changes"`
}
