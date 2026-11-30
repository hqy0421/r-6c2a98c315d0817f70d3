package history

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type Manifest struct {
	Revision uint64    `json:"revision"`
	File     string    `json:"file"`
	SHA256   string    `json:"sha256"`
	Size     int64     `json:"size"`
	Created  time.Time `json:"created_at"`
}

type Store struct {
	mu  sync.Mutex
	dir string
	now func() time.Time
}

func OpenStore(dir string) (*Store, error) {
	if dir == "" {
		return nil, errors.New("history directory is required")
	}
	if err := os.MkdirAll(filepath.Join(dir, "checkpoints"), 0o750); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dir, "quarantine"), 0o750); err != nil {
		return nil, err
	}
	return &Store{dir: dir, now: func() time.Time { return time.Now().UTC() }}, nil
}

func (s *Store) Save(checkpoint Checkpoint) (Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if checkpoint.Schema == 0 {
		checkpoint.Schema = CurrentSchema
	}
	if checkpoint.Schema != CurrentSchema {
		return Manifest{}, fmt.Errorf("cannot write checkpoint schema %d", checkpoint.Schema)
	}
	current, _ := s.loadManifest()
	if checkpoint.Revision == 0 {
		checkpoint.Revision = current.Revision + 1
	}
	if checkpoint.Revision <= current.Revision {
		return Manifest{}, fmt.Errorf("checkpoint revision %d is not newer than %d", checkpoint.Revision, current.Revision)
	}
	if checkpoint.CreatedAt.IsZero() {
		checkpoint.CreatedAt = s.now()
	}
	payload, err := json.MarshalIndent(checkpoint, "", "  ")
	if err != nil {
		return Manifest{}, err
	}
	payload = append(payload, '\n')
	digest := sha256.Sum256(payload)
	name := fmt.Sprintf("checkpoint-%020d.json", checkpoint.Revision)
	path := filepath.Join(s.dir, "checkpoints", name)
	if err := atomicWrite(path, payload, 0o640); err != nil {
		return Manifest{}, err
	}
	manifest := Manifest{Revision: checkpoint.Revision, File: filepath.ToSlash(filepath.Join("checkpoints", name)), SHA256: hex.EncodeToString(digest[:]), Size: int64(len(payload)), Created: checkpoint.CreatedAt}
	manifestPayload, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return Manifest{}, err
	}
	manifestPayload = append(manifestPayload, '\n')
	if err := atomicWrite(filepath.Join(s.dir, "CURRENT.json"), manifestPayload, 0o640); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func atomicWrite(path string, payload []byte, mode os.FileMode) error {
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := file.Write(payload); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (s *Store) Load() (Checkpoint, Manifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	manifest, err := s.loadManifest()
	if err != nil {
		return Checkpoint{}, Manifest{}, err
	}
	path := filepath.Join(s.dir, filepath.FromSlash(manifest.File))
	payload, err := os.ReadFile(path)
	if err != nil {
		return Checkpoint{}, Manifest{}, err
	}
	digest := sha256.Sum256(payload)
	if hex.EncodeToString(digest[:]) != manifest.SHA256 {
		return Checkpoint{}, Manifest{}, errors.New("checkpoint digest does not match manifest")
	}
	if int64(len(payload)) != manifest.Size {
		return Checkpoint{}, Manifest{}, errors.New("checkpoint size does not match manifest")
	}
	var checkpoint Checkpoint
	if err := json.Unmarshal(payload, &checkpoint); err != nil {
		return Checkpoint{}, Manifest{}, err
	}
	if checkpoint.Schema != CurrentSchema {
		return Checkpoint{}, Manifest{}, fmt.Errorf("checkpoint schema %d requires migration", checkpoint.Schema)
	}
	if checkpoint.Revision != manifest.Revision {
		return Checkpoint{}, Manifest{}, errors.New("checkpoint revision does not match manifest")
	}
	return checkpoint, manifest, nil
}

func (s *Store) loadManifest() (Manifest, error) {
	payload, err := os.ReadFile(filepath.Join(s.dir, "CURRENT.json"))
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	if err := json.Unmarshal(payload, &manifest); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func (s *Store) HasCheckpoint() bool {
	_, err := os.Stat(filepath.Join(s.dir, "CURRENT.json"))
	return err == nil
}

func (s *Store) List() ([]Manifest, error) {
	entries, err := os.ReadDir(filepath.Join(s.dir, "checkpoints"))
	if err != nil {
		return nil, err
	}
	result := make([]Manifest, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(s.dir, "checkpoints", entry.Name())
		payload, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var checkpoint Checkpoint
		if err := json.Unmarshal(payload, &checkpoint); err != nil {
			continue
		}
		digest := sha256.Sum256(payload)
		result = append(result, Manifest{Revision: checkpoint.Revision, File: filepath.ToSlash(filepath.Join("checkpoints", entry.Name())), SHA256: hex.EncodeToString(digest[:]), Size: int64(len(payload)), Created: checkpoint.CreatedAt})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Revision < result[j].Revision })
	return result, nil
}

func (s *Store) WriteQuarantine(name string, value any) (string, error) {
	payload, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return "", err
	}
	payload = append(payload, '\n')
	digest := sha256.Sum256(payload)
	name = filepath.Base(name)
	if filepath.Ext(name) == "" {
		name += ".json"
	}
	path := filepath.Join(s.dir, "quarantine", name)
	if err := atomicWrite(path, payload, 0o640); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}
