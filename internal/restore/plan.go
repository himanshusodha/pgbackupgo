// Package restore brings a database back from the repository.
//
// A restore always happens in two steps, so nobody restores blind:
//
//  1. MakePlan works out WHAT will happen: which backups (full, then any
//     differential/incrementals), how much data, and up to which moment
//     WAL will be replayed. Nothing is touched.
//  2. Execute does it: downloads and unpacks the backups into a new data
//     directory, merges a diff/incr chain with pg_combinebackup, and writes
//     the recovery settings. Starting Postgres on that directory replays WAL
//     (fetched on demand through `pgbackupgo wal-fetch`) up to the target.
//
// Restores always go into a NEW directory. The damaged database is left
// alone, for comparison and for safety.
package restore

import (
	"context"
	"fmt"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// Target is the moment to restore to. Zero value means "everything we have".
type Target struct {
	Time time.Time // restore to this moment (UTC)
	Name string    // or to a named restore point created with `mark`
}

// IsLatest reports whether the target is "as recent as possible".
func (t Target) IsLatest() bool { return t.Time.IsZero() && t.Name == "" }

// Plan describes a restore before it runs.
type Plan struct {
	Database   string     `json:"database"`
	TargetTime *time.Time `json:"target_time,omitempty"` // nil = latest
	TargetName string     `json:"target_name,omitempty"`

	Steps         []Step    `json:"steps"`          // backups to restore, oldest first
	DownloadBytes int64     `json:"download_bytes"` // compressed bytes to fetch
	RestoredBytes int64     `json:"restored_bytes"` // size on disk afterwards (about)
	NeedsCombine  bool      `json:"needs_combine"`  // diff/incr chain: pg_combinebackup runs
	WALUntil      time.Time `json:"wal_until"`      // newest WAL in the repository
	PGVersion     int       `json:"pg_version"`     // restore with this Postgres major

	// Tablespaces of the chosen backup. Restore can put each one elsewhere.
	Tablespaces []repo.Tablespace `json:"tablespaces,omitempty"`

	chain []repo.Backup
}

// Step is one backup in the restore chain.
type Step struct {
	BackupID string          `json:"backup_id"`
	Type     repo.BackupType `json:"type"`
	StopTime time.Time       `json:"stop_time"`
	Size     int64           `json:"size"`
	Stored   int64           `json:"stored_size"`
}

// MakePlan works out how to restore db to target.
func MakePlan(ctx context.Context, r *repo.Repo, db string, target Target) (*Plan, error) {
	backups, err := r.ListBackups(ctx, db)
	if err != nil {
		return nil, err
	}
	if len(backups) == 0 {
		return nil, fmt.Errorf("no backups of %s yet: take one with `pgbackupgo backup %s`", db, db)
	}
	status, err := r.LoadStatus(ctx, db)
	if err != nil {
		return nil, err
	}

	plan := &Plan{Database: db, TargetName: target.Name}

	// A named restore point stands for the moment it was created.
	when := target.Time
	if target.Name != "" {
		point, err := findRestorePoint(ctx, r, db, target.Name)
		if err != nil {
			return nil, err
		}
		when = point.Time
	}
	if !when.IsZero() {
		t := when.UTC()
		plan.TargetTime = &t
	}

	chosen, err := chooseBackup(backups, when)
	if err != nil {
		return nil, err
	}

	// How far does our WAL go? A target past it can't be reached.
	plan.WALUntil = chosen.StopTime
	if status != nil && status.FlushedTime.After(plan.WALUntil) {
		plan.WALUntil = status.FlushedTime
	}
	if !when.IsZero() && when.After(plan.WALUntil) {
		return nil, fmt.Errorf("the newest WAL in the repository is from %s, so %s can't be reached yet; "+
			"pick an earlier time, or leave out the time to restore everything available",
			plan.WALUntil.Format(time.RFC3339), when.UTC().Format(time.RFC3339))
	}

	if plan.chain, err = repo.Chain(backups, chosen.ID); err != nil {
		return nil, err
	}
	for _, b := range plan.chain {
		plan.Steps = append(plan.Steps, Step{BackupID: b.ID, Type: b.Type, StopTime: b.StopTime, Size: b.Size(), Stored: b.StoredSize()})
		plan.DownloadBytes += b.StoredSize()
	}
	// A full backup is about the size of the database; later backups in
	// the chain only replace pages, so the full size is a good estimate.
	plan.RestoredBytes = plan.chain[0].Size()
	plan.NeedsCombine = len(plan.chain) > 1
	plan.PGVersion = chosen.PGVersion
	plan.Tablespaces = chosen.Tablespaces
	return plan, nil
}

// chooseBackup picks the newest backup that finished before when (or the
// newest of all if when is zero). A backup is only consistent from its
// stop time on, so it can't be used for an earlier target.
func chooseBackup(backups []repo.Backup, when time.Time) (*repo.Backup, error) {
	var best *repo.Backup
	for i := range backups {
		b := &backups[i]
		if !when.IsZero() && !b.StopTime.Before(when) {
			continue
		}
		if best == nil || b.StopTime.After(best.StopTime) {
			best = b
		}
	}
	if best == nil {
		earliest := backups[0].StopTime
		for _, b := range backups {
			if b.StopTime.Before(earliest) {
				earliest = b.StopTime
			}
		}
		return nil, fmt.Errorf("%s is before the oldest backup finished; the earliest moment you can restore to is %s",
			when.UTC().Format(time.RFC3339), earliest.Format(time.RFC3339))
	}
	return best, nil
}

func findRestorePoint(ctx context.Context, r *repo.Repo, db, name string) (*repo.RestorePoint, error) {
	points, err := r.ListRestorePoints(ctx, db)
	if err != nil {
		return nil, err
	}
	// If a name was reused, the newest one wins (as Postgres does).
	for i := len(points) - 1; i >= 0; i-- {
		if points[i].Name == name {
			return &points[i], nil
		}
	}
	return nil, fmt.Errorf("no restore point named %q (see `pgbackupgo restore-points %s`)", name, db)
}
