package daemon

import (
	"context"
	"fmt"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/lock"
	"github.com/himanshusodha/pgbackupgo/internal/notify"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/testrestore"
)

// alert posts to the webhook, if one is configured. The caller has already
// written the log line.
func (d *Daemon) alert(ctx context.Context, event, db, text string) {
	if d.cfg.Alerts.WebhookURL == "" {
		return
	}
	err := notify.Send(ctx, d.cfg.Alerts.WebhookURL, notify.Event{
		Text:  d.redactor.Clean(fmt.Sprintf("pgbackupgo [%s] %s", db, text)),
		Event: event, Database: db, Time: time.Now().UTC(),
	})
	if err != nil {
		d.stats.webhookFailed()
		d.log.Warn("alert not delivered", "event", event, "database", db, "error", err)
	}
}

// monitorInterval is how often the slot is measured and test restores are
// checked for being due.
const monitorInterval = time.Minute

// alertRepeat is how often a lasting WAL problem is reported again.
const alertRepeat = time.Hour

type walState struct {
	alerting bool
	sent     time.Time
}

// walAlert decides what to say about a slot measurement; "" means nothing.
func walAlert(u pg.SlotUsage, threshold uint64, st *walState, now time.Time) (event, text string) {
	var problem string
	switch {
	case u.Lost:
		event, problem = "wal_lost", "the server gave up the replication slot: WAL is lost. "+
			"Take a new full backup after streaming resumes (`pgbackupgo slot drop`, then restart)"
	case u.Held > threshold:
		event, problem = "wal_lag", fmt.Sprintf("the replication slot holds %d MB of WAL on the database server "+
			"(warning at %d MB); its disk fills if this keeps growing", u.Held>>20, threshold>>20)
	case st.alerting:
		st.alerting = false
		return "wal_ok", fmt.Sprintf("WAL on the database server is back to %d MB", u.Held>>20)
	default:
		return "", ""
	}
	if st.alerting && now.Sub(st.sent) < alertRepeat {
		return "", ""
	}
	st.alerting, st.sent = true, now
	return event, problem
}

// runMonitor watches the WAL each slot holds.
func (d *Daemon) runMonitor(ctx context.Context) {
	states := map[string]*walState{}
	ticker := time.NewTicker(monitorInterval)
	defer ticker.Stop()
	for {
		for _, db := range d.cfg.Databases {
			d.checkSlot(ctx, db, states)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (d *Daemon) checkSlot(ctx context.Context, db config.Database, states map[string]*walState) {
	measureCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	u, err := pg.MeasureSlot(measureCtx, db.URL, db.Slot)
	if err != nil {
		d.stats.setSlot(db.Name, nil)
		if ctx.Err() == nil {
			d.log.Warn("cannot measure the replication slot", "database", db.Name, "error", err)
		}
		return
	}
	d.stats.setSlot(db.Name, &u)
	if d.cfg.Alerts.WALWarnMB < 0 || !u.Exists {
		return
	}
	st := states[db.Name]
	if st == nil {
		st = &walState{}
		states[db.Name] = st
	}
	if event, text := walAlert(u, uint64(d.cfg.Alerts.WALWarnMB)<<20, st, time.Now()); event != "" {
		d.log.Warn(text, "database", db.Name, "slot", db.Slot)
		d.alert(ctx, event, db.Name, text)
	}
}

// runTestRestores restores the newest backup of each database every
// test_restore.every. The last run is remembered in the repository, so
// restarts neither skip nor repeat it.
func (d *Daemon) runTestRestores(ctx context.Context) {
	tried := map[string]time.Time{} // in case the result cannot be saved
	ticker := time.NewTicker(monitorInterval)
	defer ticker.Stop()
	for {
		for _, db := range d.cfg.Databases {
			if ctx.Err() != nil {
				return
			}
			if time.Since(tried[db.Name]) < d.cfg.TestRestore.Every.Duration {
				continue
			}
			if d.testRestore(ctx, db.Name) {
				tried[db.Name] = time.Now()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// testRestore runs a test restore of db if one is due, and reports whether it
// ran.
func (d *Daemon) testRestore(ctx context.Context, db string) bool {
	due := func(ctx context.Context) bool {
		last, err := d.repo.LoadTestRestore(ctx, db)
		if err != nil {
			d.log.Warn("test restore: cannot read the last result", "database", db, "error", err)
			return false
		}
		if last != nil {
			d.stats.setTestRestore(db, *last)
			if time.Since(last.FinishedAt) < d.cfg.TestRestore.Every.Duration {
				return false
			}
		}
		backups, err := d.repo.ListBackups(ctx, db)
		return err == nil && len(backups) > 0
	}
	if !due(ctx) {
		return false
	}
	l, lockCtx, err := lock.Acquire(ctx, d.repo.Store, lock.TestRestorePrefix(db), "test restore", d.opts.Lock)
	if err != nil {
		d.log.Info("test restore waits", "database", db, "reason", err)
		return false
	}
	defer func() {
		if err := l.Release(); err != nil {
			d.log.Warn("could not release the test restore lock", "database", db, "error", err)
		}
	}()
	if !due(lockCtx) { // someone else may just have finished one
		return false
	}
	d.log.Info("test restore started", "database", db)
	id, err := testrestore.Run(lockCtx, d.cfg, d.repo, db, d.opts.Binary, d.log)
	if ctx.Err() != nil {
		return false // shutting down: run again after the restart
	}
	d.reportTestRestore(ctx, db, id, err)
	return true
}

func (d *Daemon) reportTestRestore(ctx context.Context, db, id string, err error) {
	if err != nil && id != "" {
		// Retention may have removed the backup while we were restoring it.
		if backups, lerr := d.repo.ListBackups(ctx, db); lerr == nil && !hasBackup(backups, id) {
			d.log.Info("test restore: the backup was removed by retention meanwhile", "database", db, "backup", id)
			return
		}
	}
	res := testRestoreResult(id, err, d.redactor)
	d.stats.setTestRestore(db, res)
	if serr := d.repo.SaveTestRestore(ctx, db, res); serr != nil {
		d.log.Warn("test restore: cannot save the result", "database", db, "error", serr)
	}
	if err != nil {
		d.log.Error("test restore failed", "database", db, "backup", id, "error", err)
		d.alert(ctx, "test_restore_failed", db, "test restore of backup "+id+" failed: "+err.Error())
		return
	}
	d.log.Info("test restore succeeded", "database", db, "backup", id)
	d.alert(ctx, "test_restore_ok", db, "test restore of backup "+id+" succeeded")
}
