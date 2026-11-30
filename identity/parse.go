package identity

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var (
	systemdScope = regexp.MustCompile(`(?:cri-containerd|crio|docker)-([0-9a-f]{12,64})\.scope`)
	cgroupIDLine = regexp.MustCompile(`^([0-9]+)$`)
)

type CgroupReference struct {
	Path        string `json:"path"`
	Runtime     string `json:"runtime"`
	ContainerID string `json:"container_id"`
	CgroupID    uint64 `json:"cgroup_id"`
}

// ParseCgroupReference accepts the two shapes used by the demo agent: a
// cgroupfs path with a final hexadecimal container id, or a systemd scope.
// The numeric inode-like cgroup id remains authoritative when supplied.
func ParseCgroupReference(path string, numericID string) (CgroupReference, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return CgroupReference{}, errors.New("cgroup path is required")
	}
	if !strings.HasPrefix(path, "/") {
		return CgroupReference{}, errors.New("cgroup path must be absolute")
	}
	var id uint64
	if cgroupIDLine.MatchString(strings.TrimSpace(numericID)) {
		parsed, err := strconv.ParseUint(strings.TrimSpace(numericID), 10, 64)
		if err != nil || parsed == 0 {
			return CgroupReference{}, fmt.Errorf("invalid numeric cgroup id %q", numericID)
		}
		id = parsed
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	leaf := parts[len(parts)-1]
	ref := CgroupReference{Path: path, CgroupID: id}
	if match := systemdScope.FindStringSubmatch(leaf); len(match) == 2 {
		ref.ContainerID = match[1]
		switch {
		case strings.HasPrefix(leaf, "cri-containerd"):
			ref.Runtime = "containerd"
		case strings.HasPrefix(leaf, "crio"):
			ref.Runtime = "cri-o"
		default:
			ref.Runtime = "docker"
		}
		return ref, nil
	}
	if len(leaf) >= 12 && isHex(leaf) {
		ref.ContainerID = leaf
		ref.Runtime = "cgroupfs"
		return ref, nil
	}
	return CgroupReference{}, fmt.Errorf("unsupported cgroup leaf %q", leaf)
}

func isHex(value string) bool {
	for _, r := range value {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}
