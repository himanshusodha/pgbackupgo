package daemon

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/backup"
	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/lock"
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
			backups, err := d.repo.ListBackups(ctx, db.Name)
			if err != nil {
				d.log.Error("scheduler: list backups", "database", db.Name, "error", err)
				continue
			}
			d.stats.setBackups(db.Name, backups)
			if failedRecently(db.Name) || d.jobs.Busy(db.Name) {
				continue
			}
			typ, due := nextBackup(time.Now(), backups, db)
			if !due {
				continue
			}
			_, err = d.startBackup(ctx, db, typ, true, func(err error) {
				if err != nil {
					mu.Lock()
					lastFailure[db.Name] = time.Now()
					mu.Unlock()
				}
			})
			switch {
			case err == nil || errors.Is(err, ErrBusy) || errors.Is(err, errNotDue):
			case errors.Is(err, lock.ErrHeld):
				d.log.Info("scheduled backup waits", "database", db.Name, "reason", err)
			default:
				d.log.Error("scheduler: start backup", "database", db.Name, "error", err)
				d.alert(ctx, "backup_failed", db.Name, "backup could not start: "+err.Error())
				mu.Lock()
				lastFailure[db.Name] = time.Now()
				mu.Unlock()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// errNotDue means another process took the backup while we got the lock.
var errNotDue = errors.New("the backup is no longer due")

// startBackup takes the repository lock, then runs a backup job and retention
// under it. With scheduled set, the schedule is checked again once the lock is
// held, so two daemons never take the same backup twice. done (optional) is
// called with the outcome from the job goroutine.
func (d *Daemon) startBackup(ctx context.Context, db config.Database, typ repo.BackupType, scheduled bool, done func(error)) (Job, error) {
	if d.jobs.Busy(db.Name) {
		return Job{}, ErrBusy
	}
	l, lockCtx, err := lock.Acquire(ctx, d.repo.Store, lock.Prefix(db.Name), "backup", d.opts.Lock)
	if err != nil {
		return Job{}, err
	}
	release := func() {
		if err := l.Release(); err != nil {
			d.log.Warn("could not release the repository lock", "database", db.Name, "error", err)
		}
	}
	if scheduled {
		backups, err := d.repo.ListBackups(lockCtx, db.Name)
		if err != nil {
			release()
			return Job{}, err
		}
		var due bool
		if typ, due = nextBackup(time.Now(), backups, db); !due {
			release()
			return Job{}, errNotDue
		}
		d.log.Info("scheduled backup due", "database", db.Name, "type", typ)
	}
	job, err := d.jobs.Start(ctx, "backup", db.Name, true, func(context.Context) (any, error) {
		defer release()
		b, err := backup.Run(lockCtx, d.repo, db, backup.Options{
			Type:           typ,
			FastCheckpoint: *d.cfg.Backup.FastCheckpoint,
			MaxRateKB:      d.cfg.Backup.MaxRateKB,
			Log:            d.log,
		})
		if err != nil && errors.Is(context.Cause(lockCtx), lock.ErrLost) {
			err = fmt.Errorf("%w: %w", lock.ErrLost, err)
		}
		if done != nil {
			done(err)
		}
		// A backup stopped by shutting down is not a failure to report.
		if ctx.Err() == nil {
			d.stats.backupDone(db.Name, err)
		}
		if err != nil {
			d.log.Error("backup failed", "database", db.Name, "error", err)
			if ctx.Err() == nil {
				d.alert(ctx, "backup_failed", db.Name, "backup failed: "+err.Error())
			}
			return nil, err
		}
		d.applyRetention(lockCtx, db)
		if backups, err := d.repo.ListBackups(lockCtx, db.Name); err == nil {
			d.stats.setBackups(db.Name, backups)
		}
		return b, nil
	})
	if err != nil {
		release()
	}
	return job, err
}

// applyRetention deletes what the database's policy no longer wants. The
// caller holds the repository lock.
func (d *Daemon) applyRetention(ctx context.Context, db config.Database) {
	policy := repo.Policy{KeepFull: db.KeepFull, KeepDays: db.KeepDays}
	if policy.Unlimited() {
		return
	}
	plan, err := d.repo.ApplyRetention(ctx, db.Name, policy, time.Now())
	if err != nil {
		d.log.Error("retention failed", "database", db.Name, "error", err)
		d.alert(ctx, "retention_failed", db.Name, "retention failed: "+err.Error())
	} else if len(plan.Delete)+len(plan.DeleteWAL) > 0 {
		d.log.Info("retention", "database", db.Name, "deleted_backups", len(plan.Delete), "deleted_wal", len(plan.DeleteWAL))
	}
}
