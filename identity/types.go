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

func (i Instance) Contains(ts time.Time) bool {
	if ts.Before(i.StartedAt) {
		return false
	}
	return i.FinishedAt == nil || ts.Before(*i.FinishedAt)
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
