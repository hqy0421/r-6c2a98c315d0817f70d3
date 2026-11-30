package history

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type AuditEvent struct {
	Sequence uint64         `json:"sequence"`
	At       time.Time      `json:"at"`
	Kind     string         `json:"kind"`
	Subject  string         `json:"subject"`
	Data     map[string]any `json:"data,omitempty"`
	Previous string         `json:"previous"`
	Digest   string         `json:"digest"`
}

type AuditLog struct{ path string }

func OpenAuditLog(path string) (*AuditLog, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("audit path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, err
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		if err := os.WriteFile(path, nil, 0o640); err != nil {
			return nil, err
		}
	}
	return &AuditLog{path: path}, nil
}

func (a *AuditLog) Append(kind, subject string, data map[string]any) (AuditEvent, error) {
	if strings.TrimSpace(kind) == "" || strings.TrimSpace(subject) == "" {
		return AuditEvent{}, errors.New("audit kind and subject are required")
	}
	events, err := a.ReadAll()
	if err != nil {
		return AuditEvent{}, err
	}
	event := AuditEvent{Sequence: uint64(len(events) + 1), At: time.Now().UTC(), Kind: kind, Subject: subject, Data: data}
	if len(events) > 0 {
		event.Previous = events[len(events)-1].Digest
	}
	event.Digest = digestEvent(event)
	payload, err := json.Marshal(event)
	if err != nil {
		return AuditEvent{}, err
	}
	payload = append(payload, '\n')
	file, err := os.OpenFile(a.path, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		return AuditEvent{}, err
	}
	if _, err = file.Write(payload); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	return event, err
}

func digestEvent(event AuditEvent) string {
	copy := event
	copy.Digest = ""
	payload, _ := json.Marshal(copy)
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func (a *AuditLog) ReadAll() ([]AuditEvent, error) {
	file, err := os.Open(a.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 4<<20)
	var result []AuditEvent
	previous := ""
	for scanner.Scan() {
		var event AuditEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return result, err
		}
		if event.Sequence != uint64(len(result)+1) {
			return result, fmt.Errorf("audit sequence %d follows %d", event.Sequence, len(result))
		}
		if event.Previous != previous {
			return result, fmt.Errorf("audit previous digest mismatch at %d", event.Sequence)
		}
		if digestEvent(event) != event.Digest {
			return result, fmt.Errorf("audit digest mismatch at %d", event.Sequence)
		}
		previous = event.Digest
		result = append(result, event)
	}
	return result, scanner.Err()
}

type FileEvidence struct {
	Path     string    `json:"path"`
	Size     int64     `json:"size"`
	SHA256   string    `json:"sha256"`
	Modified time.Time `json:"modified"`
}
type EvidenceManifest struct {
	Root      string         `json:"root"`
	CreatedAt time.Time      `json:"created_at"`
	Files     []FileEvidence `json:"files"`
	Digest    string         `json:"digest"`
}

func BuildEvidenceManifest(root string, exclude func(string) bool) (EvidenceManifest, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return EvidenceManifest{}, err
	}
	manifest := EvidenceManifest{Root: root, CreatedAt: time.Now().UTC()}
	err = filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		if exclude != nil && exclude(rel) {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		hash := sha256.New()
		size, copyErr := io.Copy(hash, file)
		closeErr := file.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		manifest.Files = append(manifest.Files, FileEvidence{Path: rel, Size: size, SHA256: hex.EncodeToString(hash.Sum(nil)), Modified: info.ModTime().UTC()})
		return nil
	})
	if err != nil {
		return manifest, err
	}
	sort.Slice(manifest.Files, func(i, j int) bool { return manifest.Files[i].Path < manifest.Files[j].Path })
	digest := sha256.New()
	for _, file := range manifest.Files {
		fmt.Fprintf(digest, "%s  %d  %s\n", file.SHA256, file.Size, file.Path)
	}
	manifest.Digest = hex.EncodeToString(digest.Sum(nil))
	return manifest, nil
}

func CompareEvidence(left, right EvidenceManifest) []string {
	l := make(map[string]FileEvidence, len(left.Files))
	r := make(map[string]FileEvidence, len(right.Files))
	for _, f := range left.Files {
		l[f.Path] = f
	}
	for _, f := range right.Files {
		r[f.Path] = f
	}
	var diff []string
	for path, a := range l {
		b, ok := r[path]
		switch {
		case !ok:
			diff = append(diff, "removed "+path)
		case a.SHA256 != b.SHA256:
			diff = append(diff, "changed "+path)
		}
	}
	for path := range r {
		if _, ok := l[path]; !ok {
			diff = append(diff, "added "+path)
		}
	}
	sort.Strings(diff)
	return diff
}

func WriteEvidenceManifest(path string, manifest EvidenceManifest) error {
	payload, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	return atomicWrite(path, payload, 0o640)
}
