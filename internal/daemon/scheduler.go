package daemon

import (
	"context"
	"sync"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/backup"
	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// retryAfterFailure stops a broken database from being retried every tick.
const retryAfterFailure = 10 * time.Minute

// nextBackup decides which backup, if any, is due for db right now.
//
// The decision is made only from the backups already in the repository, so
// it survives restarts: if the daemon was down when a backup was due, it
// runs as soon as the daemon is back.
//
//	no full backup yet              → full (if any schedule is set)
//	full_every passed since a full  → full
//	diff_every passed since a full or diff → differential
//	incr_every passed since any backup     → incremental
func nextBackup(now time.Time, backups []repo.Backup, db config.Database) (repo.BackupType, bool) {
	full, diff, incr := db.FullEvery.Duration, db.DiffEvery.Duration, db.IncrEvery.Duration
	if full <= 0 && diff <= 0 && incr <= 0 {
		return "", false // no schedule for this database
	}

	var lastFull, lastFullOrDiff, lastAny time.Time
	for _, b := range backups {
		t := b.StartTime
		if t.After(lastAny) {
			lastAny = t
		}
		if b.Type == repo.Full && t.After(lastFull) {
			lastFull = t
		}
		if b.Type != repo.Incremental && t.After(lastFullOrDiff) {
			lastFullOrDiff = t
		}
	}

	switch {
	case lastFull.IsZero():
		return repo.Full, true
	case full > 0 && now.Sub(lastFull) >= full:
		return repo.Full, true
	case diff > 0 && now.Sub(lastFullOrDiff) >= diff:
		return repo.Differential, true
	case incr > 0 && now.Sub(lastAny) >= incr:
		return repo.Incremental, true
	}
	return "", false
}

// runScheduler checks every database's schedule once per tick.
func (d *Daemon) runScheduler(ctx context.Context) {
	// Written by backup jobs (their goroutines), read here: needs a lock.
	var mu sync.Mutex
	lastFailure := map[string]time.Time{}
	failedRecently := func(db string) bool {
		mu.Lock()
		defer mu.Unlock()
		return time.Since(lastFailure[db]) < retryAfterFailure
	}
	ticker := time.NewTicker(d.opts.SchedulerTick)
	defer ticker.Stop()
	for {
		for _, db := range d.cfg.Databases {
			if failedRecently(db.Name) || d.jobs.Busy(db.Name) {
				continue
			}
			backups, err := d.repo.ListBackups(ctx, db.Name)
			if err != nil {
				d.log.Error("scheduler: list backups", "database", db.Name, "error", err)
				continue
			}
			typ, due := nextBackup(time.Now(), backups, db)
			if !due {
				continue
			}
			d.log.Info("scheduled backup due", "database", db.Name, "type", typ)
			_, err = d.startBackup(ctx, db, typ, func(err error) {
				if err != nil {
					mu.Lock()
					lastFailure[db.Name] = time.Now()
					mu.Unlock()
				}
			})
			if err != nil && err != ErrBusy {
				d.log.Error("scheduler: start backup", "database", db.Name, "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// startBackup runs a backup job and then retention. done (optional) is
// called with the outcome from the job goroutine.
func (d *Daemon) startBackup(ctx context.Context, db config.Database, typ repo.BackupType, done func(error)) (Job, error) {
	return d.jobs.Start(ctx, "backup", db.Name, true, func(ctx context.Context) (any, error) {
		b, err := backup.Run(ctx, d.repo, db, backup.Options{
			Type:           typ,
			FastCheckpoint: *d.cfg.Backup.FastCheckpoint,
			MaxRateKB:      d.cfg.Backup.MaxRateKB,
			Log:            d.log,
		})
		if done != nil {
			done(err)
		}
		if err != nil {
			d.log.Error("backup failed", "database", db.Name, "error", err)
			return nil, err
		}
		if db.KeepFull > 0 {
			plan, err := d.repo.ApplyRetention(ctx, db.Name, db.KeepFull, time.Now())
			if err != nil {
				d.log.Error("retention failed", "database", db.Name, "error", err)
			} else if len(plan.Delete)+len(plan.DeleteWAL) > 0 {
				d.log.Info("retention", "database", db.Name, "deleted_backups", len(plan.Delete), "deleted_wal", len(plan.DeleteWAL))
			}
		}
		return b, nil
	})
}
