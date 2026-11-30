package history

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type RetentionPlan struct {
	RequestedBefore time.Time `json:"requested_before"`
	EffectiveBefore time.Time `json:"effective_before"`
	ProtectedStart  time.Time `json:"protected_start"`
	CandidateCount  int64     `json:"candidate_count"`
	CandidateBytes  int64     `json:"candidate_bytes"`
	Reason          string    `json:"reason"`
}

type RetentionResult struct {
	Plan       RetentionPlan `json:"plan"`
	Deleted    int64         `json:"deleted"`
	DeletedAt  time.Time     `json:"deleted_at"`
	Vacuumed   bool          `json:"vacuumed"`
	FileBefore int64         `json:"file_before"`
	FileAfter  int64         `json:"file_after"`
}

func (c *Catalog) PlanRetention(ctx context.Context, requested, protected time.Time) (RetentionPlan, error) {
	if requested.IsZero() {
		return RetentionPlan{}, errors.New("requested retention boundary is required")
	}
	effective := requested
	reason := "requested boundary"
	if !protected.IsZero() && protected.Before(effective) {
		effective = protected
		reason = "oldest active query or checkpoint protects earlier intervals"
	}
	plan := RetentionPlan{RequestedBefore: requested, EffectiveBefore: effective, ProtectedStart: protected, Reason: reason}
	err := c.db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(LENGTH(payload_json)),0) FROM intervals WHERE end_ns <= ?`, effective.UnixNano()).Scan(&plan.CandidateCount, &plan.CandidateBytes)
	return plan, err
}

func (c *Catalog) ApplyRetention(ctx context.Context, plan RetentionPlan, vacuum bool) (RetentionResult, error) {
	if plan.EffectiveBefore.IsZero() {
		return RetentionResult{}, errors.New("retention plan has no effective boundary")
	}
	result := RetentionResult{Plan: plan, DeletedAt: time.Now().UTC()}
	if info, err := os.Stat(c.path); err == nil {
		result.FileBefore = info.Size()
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return result, err
	}
	deleteResult, err := tx.ExecContext(ctx, `DELETE FROM intervals WHERE end_ns <= ?`, plan.EffectiveBefore.UnixNano())
	if err != nil {
		tx.Rollback()
		return result, err
	}
	if result.Deleted, err = deleteResult.RowsAffected(); err != nil {
		tx.Rollback()
		return result, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO metadata(key,value,updated_at_ns) VALUES('retention_start',?,?)
ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at_ns=excluded.updated_at_ns`, plan.EffectiveBefore.Format(time.RFC3339Nano), result.DeletedAt.UnixNano()); err != nil {
		tx.Rollback()
		return result, err
	}
	if err := tx.Commit(); err != nil {
		return result, err
	}
	if vacuum && result.Deleted > 0 {
		if _, err := c.db.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			return result, err
		}
		if _, err := c.db.ExecContext(ctx, "VACUUM"); err != nil {
			return result, err
		}
		result.Vacuumed = true
	}
	if info, err := os.Stat(c.path); err == nil {
		result.FileAfter = info.Size()
	}
	return result, nil
}

type Segment struct {
	Path       string    `json:"path"`
	FirstFrame uint64    `json:"first_frame"`
	LastFrame  uint64    `json:"last_frame"`
	FirstTime  time.Time `json:"first_time"`
	LastTime   time.Time `json:"last_time"`
	Bytes      int64     `json:"bytes"`
	Sealed     bool      `json:"sealed"`
}

type SegmentPlan struct {
	KeepFrom          time.Time `json:"keep_from"`
	ProtectedSequence uint64    `json:"protected_sequence"`
	Delete            []Segment `json:"delete"`
	Keep              []Segment `json:"keep"`
	Blocked           []Segment `json:"blocked"`
}

func PlanSegments(segments []Segment, keepFrom time.Time, protectedSequence uint64) SegmentPlan {
	plan := SegmentPlan{KeepFrom: keepFrom, ProtectedSequence: protectedSequence}
	copySegments := append([]Segment(nil), segments...)
	sort.Slice(copySegments, func(i, j int) bool {
		if copySegments[i].FirstFrame != copySegments[j].FirstFrame {
			return copySegments[i].FirstFrame < copySegments[j].FirstFrame
		}
		return filepath.Clean(copySegments[i].Path) < filepath.Clean(copySegments[j].Path)
	})
	for _, segment := range copySegments {
		switch {
		case !segment.Sealed:
			plan.Keep = append(plan.Keep, segment)
		case segment.LastFrame >= protectedSequence && protectedSequence != 0:
			plan.Blocked = append(plan.Blocked, segment)
		case !keepFrom.IsZero() && segment.LastTime.Before(keepFrom):
			plan.Delete = append(plan.Delete, segment)
		default:
			plan.Keep = append(plan.Keep, segment)
		}
	}
	return plan
}

func ValidateSegments(segments []Segment) error {
	copySegments := append([]Segment(nil), segments...)
	sort.Slice(copySegments, func(i, j int) bool { return copySegments[i].FirstFrame < copySegments[j].FirstFrame })
	for i, segment := range copySegments {
		if segment.Path == "" || segment.FirstFrame == 0 || segment.LastFrame < segment.FirstFrame {
			return fmt.Errorf("invalid segment at index %d", i)
		}
		if i > 0 && copySegments[i-1].LastFrame >= segment.FirstFrame {
			return fmt.Errorf("segments %s and %s overlap", copySegments[i-1].Path, segment.Path)
		}
	}
	return nil
}
