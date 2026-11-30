package history

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"metricferry/delta"
	"metricferry/identity"

	_ "modernc.org/sqlite"
)

const catalogSchema = `
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS metadata (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL,
  updated_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS instances (
  instance_key TEXT PRIMARY KEY,
  node TEXT NOT NULL,
  cgroup_id INTEGER NOT NULL,
  generation INTEGER NOT NULL,
  name TEXT NOT NULL,
  started_at_ns INTEGER NOT NULL,
  finished_at_ns INTEGER,
  namespace TEXT NOT NULL,
  pod_uid TEXT NOT NULL,
  pod_name TEXT NOT NULL,
  controller_uid TEXT NOT NULL,
  controller_name TEXT NOT NULL,
  container_name TEXT NOT NULL,
  identity_version INTEGER NOT NULL,
  source TEXT NOT NULL,
  payload_json BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS instances_pod_lifetime
  ON instances(pod_uid, started_at_ns, finished_at_ns);
CREATE INDEX IF NOT EXISTS instances_controller_lifetime
  ON instances(controller_uid, started_at_ns, finished_at_ns);
CREATE TABLE IF NOT EXISTS intervals (
  interval_id TEXT PRIMARY KEY,
  instance_key TEXT NOT NULL REFERENCES instances(instance_key),
  start_ns INTEGER NOT NULL,
  end_ns INTEGER NOT NULL,
  cpu_delta_ns INTEGER NOT NULL,
  wall_ns INTEGER NOT NULL,
  memory_end_bytes INTEGER NOT NULL,
  memory_peak_bytes INTEGER NOT NULL,
  oom_delta INTEGER NOT NULL,
  reliability TEXT NOT NULL,
  uncertainty_ns INTEGER NOT NULL,
  identity_version INTEGER NOT NULL,
  calibration_version INTEGER NOT NULL,
  payload_json BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS intervals_instance_window
  ON intervals(instance_key, end_ns, start_ns);
CREATE TABLE IF NOT EXISTS rejected_intervals (
  rejection_id INTEGER PRIMARY KEY AUTOINCREMENT,
  instance_key TEXT NOT NULL,
  sample_sequence INTEGER NOT NULL,
  reason TEXT NOT NULL,
  detail TEXT NOT NULL,
  observed_at_ns INTEGER NOT NULL,
  created_at_ns INTEGER NOT NULL,
  UNIQUE(instance_key, sample_sequence, reason)
);
CREATE TABLE IF NOT EXISTS migrations (
  migration_id TEXT PRIMARY KEY,
  source_path TEXT NOT NULL,
  source_sha256 TEXT NOT NULL,
  read_count INTEGER NOT NULL,
  migrated_count INTEGER NOT NULL,
  quarantined_count INTEGER NOT NULL,
  created_at_ns INTEGER NOT NULL,
  report_json BLOB NOT NULL
);
`

type Catalog struct {
	db   *sql.DB
	path string
}

func OpenCatalog(path string) (*Catalog, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("catalog path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000;"); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, catalogSchema); err != nil {
		db.Close()
		return nil, err
	}
	return &Catalog{db: db, path: path}, nil
}

func (c *Catalog) PutInstance(ctx context.Context, in identity.Instance) error {
	if err := in.Validate(); err != nil {
		return err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return err
	}
	var finished any
	if in.FinishedAt != nil {
		finished = in.FinishedAt.UnixNano()
	}
	_, err = c.db.ExecContext(ctx, `
INSERT INTO instances (
  instance_key,node,cgroup_id,generation,name,started_at_ns,finished_at_ns,
  namespace,pod_uid,pod_name,controller_uid,controller_name,container_name,
  identity_version,source,payload_json
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(instance_key) DO UPDATE SET
  finished_at_ns=excluded.finished_at_ns,
  namespace=excluded.namespace,pod_uid=excluded.pod_uid,pod_name=excluded.pod_name,
  controller_uid=excluded.controller_uid,controller_name=excluded.controller_name,
  container_name=excluded.container_name,identity_version=excluded.identity_version,
  source=excluded.source,payload_json=excluded.payload_json
WHERE excluded.identity_version >= instances.identity_version`,
		in.Key.String(), in.Key.Node, in.Key.CgroupID, in.Key.Generation, in.Name,
		in.StartedAt.UnixNano(), finished, in.Workload.Namespace, in.Workload.PodUID,
		in.Workload.PodName, in.Workload.ControllerUID, in.Workload.ControllerName,
		in.Workload.ContainerName, in.Version, in.Source, payload)
	return err
}

func (c *Catalog) PutInterval(ctx context.Context, interval delta.Interval) (bool, error) {
	if err := interval.Validate(); err != nil {
		return false, err
	}
	payload, err := json.Marshal(interval)
	if err != nil {
		return false, err
	}
	result, err := c.db.ExecContext(ctx, `
INSERT OR IGNORE INTO intervals (
  interval_id,instance_key,start_ns,end_ns,cpu_delta_ns,wall_ns,
  memory_end_bytes,memory_peak_bytes,oom_delta,reliability,uncertainty_ns,
  identity_version,calibration_version,payload_json
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		interval.ID, interval.Instance.String(), interval.Start.UnixNano(), interval.End.UnixNano(),
		interval.CPUDeltaNanos, interval.WallNanos, interval.MemoryEndBytes, interval.MemoryPeakBytes,
		interval.OOMDelta, interval.Reliability, interval.Uncertainty.Nanoseconds(),
		interval.IdentityVersion, interval.CalibrationVer, payload)
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	return rows == 1, err
}

func (c *Catalog) PutRejected(ctx context.Context, key identity.InstanceKey, sequence uint64, reason, detail string, observed time.Time) error {
	_, err := c.db.ExecContext(ctx, `
INSERT OR IGNORE INTO rejected_intervals (
 instance_key,sample_sequence,reason,detail,observed_at_ns,created_at_ns
) VALUES (?,?,?,?,?,?)`, key.String(), sequence, reason, detail, observed.UnixNano(), time.Now().UTC().UnixNano())
	return err
}

func (c *Catalog) Intervals(ctx context.Context, keys []identity.InstanceKey, start, end time.Time) ([]delta.Interval, error) {
	if len(keys) == 0 || !end.After(start) {
		return nil, nil
	}
	placeholders := make([]string, len(keys))
	args := make([]any, 0, len(keys)+2)
	for i, key := range keys {
		placeholders[i] = "?"
		args = append(args, key.String())
	}
	args = append(args, start.UnixNano(), end.UnixNano())
	query := `SELECT payload_json FROM intervals WHERE instance_key IN (` + strings.Join(placeholders, ",") + `) AND end_ns > ? AND start_ns < ? ORDER BY start_ns,end_ns,interval_id`
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []delta.Interval
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		var interval delta.Interval
		if err := json.Unmarshal(payload, &interval); err != nil {
			return nil, err
		}
		result = append(result, interval)
	}
	return result, rows.Err()
}

func (c *Catalog) LoadInstances(ctx context.Context) ([]identity.Instance, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT payload_json FROM instances ORDER BY node,cgroup_id,generation`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []identity.Instance
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		var in identity.Instance
		if err := json.Unmarshal(payload, &in); err != nil {
			return nil, err
		}
		result = append(result, in)
	}
	return result, rows.Err()
}

type CatalogStats struct {
	Path              string    `json:"path"`
	Instances         int64     `json:"instances"`
	Intervals         int64     `json:"intervals"`
	RejectedIntervals int64     `json:"rejected_intervals"`
	Migrations        int64     `json:"migrations"`
	EarliestInterval  time.Time `json:"earliest_interval,omitempty"`
	LatestInterval    time.Time `json:"latest_interval,omitempty"`
	FileBytes         int64     `json:"file_bytes"`
}

func (c *Catalog) Stats(ctx context.Context) (CatalogStats, error) {
	stats := CatalogStats{Path: c.path}
	for table, target := range map[string]*int64{
		"instances": &stats.Instances, "intervals": &stats.Intervals,
		"rejected_intervals": &stats.RejectedIntervals, "migrations": &stats.Migrations,
	} {
		if err := c.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(target); err != nil {
			return stats, err
		}
	}
	var first, last sql.NullInt64
	if err := c.db.QueryRowContext(ctx, `SELECT MIN(start_ns),MAX(end_ns) FROM intervals`).Scan(&first, &last); err != nil {
		return stats, err
	}
	if first.Valid {
		stats.EarliestInterval = time.Unix(0, first.Int64).UTC()
	}
	if last.Valid {
		stats.LatestInterval = time.Unix(0, last.Int64).UTC()
	}
	if info, err := os.Stat(c.path); err == nil {
		stats.FileBytes = info.Size()
	}
	return stats, nil
}

func (c *Catalog) Verify(ctx context.Context) ([]string, error) {
	var integrity string
	if err := c.db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		return nil, err
	}
	if integrity != "ok" {
		return []string{integrity}, nil
	}
	rows, err := c.db.QueryContext(ctx, `
SELECT interval_id FROM intervals i
LEFT JOIN instances n ON n.instance_key=i.instance_key
WHERE n.instance_key IS NULL ORDER BY interval_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var problems []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		problems = append(problems, "interval without instance: "+id)
	}
	sort.Strings(problems)
	return problems, rows.Err()
}

func (c *Catalog) SetMetadata(ctx context.Context, key, value string) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("metadata key is required")
	}
	_, err := c.db.ExecContext(ctx, `INSERT INTO metadata(key,value,updated_at_ns) VALUES(?,?,?)
ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at_ns=excluded.updated_at_ns`, key, value, time.Now().UTC().UnixNano())
	return err
}

func (c *Catalog) Metadata(ctx context.Context, key string) (string, bool, error) {
	var value string
	err := c.db.QueryRowContext(ctx, `SELECT value FROM metadata WHERE key=?`, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return value, err == nil, err
}

func (c *Catalog) Close() error { return c.db.Close() }

func (c *Catalog) String() string { return fmt.Sprintf("sqlite:%s", c.path) }
