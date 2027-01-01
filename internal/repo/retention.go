package repo

import (
	"context"
	"sort"
	"time"
)

// RetentionPlan lists what retention keeps and deletes. It is computed
// first and applied second, so it can also be shown as a dry run.
type RetentionPlan struct {
	Keep       []Backup
	Delete     []Backup
	DeleteWAL  []string // WAL files no kept backup needs
	Incomplete []string // interrupted backups older than a day
}

// Policy says how much to keep. Both zero keeps everything; with both set, a
// backup is kept when either rule wants it.
type Policy struct {
	KeepFull int // newest N full backups
	KeepDays int // whatever a restore into the last N days needs
}

// Unlimited reports whether the policy never deletes a backup.
func (p Policy) Unlimited() bool { return p.KeepFull <= 0 && p.KeepDays <= 0 }

// PlanRetention decides what to delete under policy p at time now.
//
// Rules:
//   - An unlimited policy keeps every backup.
//   - The newest full backup is never deleted.
//   - KeepDays keeps each full with a backup that finished inside the window,
//     plus the one a restore to the very start of the window builds on.
//   - A differential or incremental is kept exactly when the full backup at
//     the root of its chain is kept. Deleting a parent would make children
//     impossible to restore.
//   - WAL older than the oldest kept backup's start is deleted: nothing can
//     use it any more. History files are always kept (they are tiny).
//   - A ".partial" segment whose complete segment also exists is stale.
func PlanRetention(backups []Backup, walNames []string, p Policy, now time.Time) RetentionPlan {
	var plan RetentionPlan

	// Which full backups survive?
	var fulls []Backup
	for _, b := range backups {
		if b.Type == Full {
			fulls = append(fulls, b)
		}
	}
	sort.Slice(fulls, func(i, j int) bool { return fulls[i].ID < fulls[j].ID })
	keptFull := map[string]bool{}
	for i, f := range fulls {
		if p.Unlimited() || (p.KeepFull > 0 && i >= len(fulls)-p.KeepFull) || i == len(fulls)-1 {
			keptFull[f.ID] = true
		}
	}
	if p.KeepDays > 0 {
		cutoff := now.Add(-time.Duration(p.KeepDays) * 24 * time.Hour)
		var anchor *Backup // newest backup finished before the window starts
		for i := range backups {
			b := &backups[i]
			chain, err := Chain(backups, b.ID)
			if err != nil {
				continue
			}
			if !b.StopTime.Before(cutoff) {
				keptFull[chain[0].ID] = true
			} else if anchor == nil || b.StopTime.After(anchor.StopTime) {
				anchor = b
			}
		}
		if anchor != nil {
			chain, _ := Chain(backups, anchor.ID)
			keptFull[chain[0].ID] = true
		}
	}

	// Keep each backup whose chain root is a kept full.
	for _, b := range backups {
		chain, err := Chain(backups, b.ID)
		if err == nil && keptFull[chain[0].ID] {
			plan.Keep = append(plan.Keep, b)
		} else {
			plan.Delete = append(plan.Delete, b) // old, or its chain is broken
		}
	}

	plan.DeleteWAL = staleWAL(plan.Keep, walNames)
	return plan
}

// staleWAL returns WAL files older than every kept backup, plus stale partials.
func staleWAL(kept []Backup, walNames []string) []string {
	if len(kept) == 0 {
		return nil // no backups yet: keep all WAL, a first backup may still need it
	}
	// The oldest kept backup's start position: WAL before it is useless.
	oldest := kept[0]
	for _, b := range kept {
		if b.ID < oldest.ID {
			oldest = b
		}
	}
	startLSN, err := ParseLSN(oldest.StartLSN)
	if err != nil || oldest.SegmentSize == 0 {
		return nil // be safe: don't delete WAL we can't reason about
	}
	segSize := oldest.SegmentSize
	firstNeeded := SegmentNo(startLSN, segSize)

	complete := map[string]bool{}
	for _, n := range walNames {
		if _, _, partial, ok := ParseSegmentName(n, segSize); ok && !partial {
			complete[n] = true
		}
	}

	var out []string
	for _, n := range walNames {
		_, segNo, partial, ok := ParseSegmentName(n, segSize)
		if !ok {
			continue // history files and anything unknown stay
		}
		switch {
		case segNo < firstNeeded:
			out = append(out, n)
		case partial && complete[n[:24]]:
			out = append(out, n)
		}
	}
	return out
}

// ApplyRetention computes the plan for db and deletes what it says.
func (r *Repo) ApplyRetention(ctx context.Context, db string, p Policy, now time.Time) (RetentionPlan, error) {
	backups, err := r.ListBackups(ctx, db)
	if err != nil {
		return RetentionPlan{}, err
	}
	wal, err := r.ListWAL(ctx, db)
	if err != nil {
		return RetentionPlan{}, err
	}
	plan := PlanRetention(backups, wal, p, now)

	// Interrupted backups are cleaned up once they are clearly not running
	// any more (their ID encodes their start time).
	incomplete, err := r.IncompleteBackups(ctx, db)
	if err != nil {
		return plan, err
	}
	for _, id := range incomplete {
		if t, ok := backupIDTime(id); ok && now.Sub(t) > 24*time.Hour {
			plan.Incomplete = append(plan.Incomplete, id)
		}
	}

	// Delete newest-first, so children go before parents. If we stop half
	// way, every remaining backup still has its parent.
	for i := len(plan.Delete) - 1; i >= 0; i-- {
		if err := r.DeleteBackup(ctx, db, plan.Delete[i].ID); err != nil {
			return plan, err
		}
	}
	for _, id := range plan.Incomplete {
		if err := r.DeleteBackup(ctx, db, id); err != nil {
			return plan, err
		}
	}
	for _, n := range plan.DeleteWAL {
		if err := r.DeleteWAL(ctx, db, n); err != nil {
			return plan, err
		}
	}
	return plan, nil
}
