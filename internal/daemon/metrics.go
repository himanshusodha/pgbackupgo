package daemon

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/notify"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// stats is what /metrics reports. The scheduler and monitor fill it, so a
// scrape never reads the repository or the database.
type stats struct {
	mu            sync.Mutex
	db            map[string]*dbStats
	webhookErrors int
}

type dbStats struct {
	listed      bool
	backups     int
	last        map[repo.BackupType]time.Time
	succeeded   int
	failed      int
	slot        *pg.SlotUsage
	testRestore *repo.TestRestore
}

func newStats() *stats { return &stats{db: map[string]*dbStats{}} }

// update runs f on the numbers of one database under the lock.
func (s *stats) update(db string, f func(*dbStats)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db[db] == nil {
		s.db[db] = &dbStats{}
	}
	f(s.db[db])
}

func (s *stats) setBackups(db string, backups []repo.Backup) {
	s.update(db, func(d *dbStats) {
		d.listed, d.backups, d.last = true, len(backups), map[repo.BackupType]time.Time{}
		for _, b := range backups {
			if b.StopTime.After(d.last[b.Type]) {
				d.last[b.Type] = b.StopTime
			}
		}
	})
}

func (s *stats) backupDone(db string, err error) {
	s.update(db, func(d *dbStats) {
		if err != nil {
			d.failed++
		} else {
			d.succeeded++
		}
	})
}

func (s *stats) setSlot(db string, u *pg.SlotUsage) {
	s.update(db, func(d *dbStats) { d.slot = u })
}

func (s *stats) setTestRestore(db string, t repo.TestRestore) {
	s.update(db, func(d *dbStats) { d.testRestore = &t })
}

func (s *stats) webhookFailed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.webhookErrors++
}

// testRestoreResult turns an outcome into what is stored, without secrets.
func testRestoreResult(id string, err error, r notify.Redactor) repo.TestRestore {
	res := repo.TestRestore{BackupID: id, FinishedAt: time.Now().UTC(), OK: err == nil}
	if err != nil {
		res.Error = r.Clean(err.Error())
	}
	return res
}

func hasBackup(backups []repo.Backup, id string) bool {
	return slices.ContainsFunc(backups, func(b repo.Backup) bool { return b.ID == id })
}

// family is one metric with all its samples, in Prometheus text format.
type family struct {
	name, kind, help string
	samples          []string
}

func (f *family) add(value float64, labels ...string) {
	var b strings.Builder
	b.WriteString(f.name)
	for i := 0; i+1 < len(labels); i += 2 {
		sep := ","
		if i == 0 {
			sep = "{"
		}
		fmt.Fprintf(&b, `%s%s="%s"`, sep, labels[i], escapeLabel(labels[i+1]))
	}
	if len(labels) > 1 {
		b.WriteString("}")
	}
	fmt.Fprintf(&b, " %g", value)
	f.samples = append(f.samples, b.String())
}

func escapeLabel(v string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v)
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (d *Daemon) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	d.writeMetrics(w)
}

func (d *Daemon) writeMetrics(w io.Writer) {
	var (
		build     = &family{name: "pgbackupgo_build_info", kind: "gauge", help: "Version of the running program."}
		backups   = &family{name: "pgbackupgo_backups", kind: "gauge", help: "Complete backups in the repository."}
		last      = &family{name: "pgbackupgo_last_backup_timestamp_seconds", kind: "gauge", help: "When the newest backup of a type finished."}
		succeeded = &family{name: "pgbackupgo_backup_success_total", kind: "counter", help: "Backups that succeeded since start."}
		failed    = &family{name: "pgbackupgo_backup_failures_total", kind: "counter", help: "Backups that failed since start."}
		streaming = &family{name: "pgbackupgo_wal_streaming", kind: "gauge", help: "1 while WAL is streaming."}
		flushed   = &family{name: "pgbackupgo_wal_flushed_timestamp_seconds", kind: "gauge", help: "Server time of the newest stored WAL."}
		held      = &family{name: "pgbackupgo_slot_held_bytes", kind: "gauge", help: "WAL the database server keeps for the slot."}
		lost      = &family{name: "pgbackupgo_slot_lost", kind: "gauge", help: "1 if the server gave the slot up."}
		restoreOK = &family{name: "pgbackupgo_test_restore_success", kind: "gauge", help: "1 if the last test restore worked."}
		restoreAt = &family{name: "pgbackupgo_test_restore_timestamp_seconds", kind: "gauge", help: "When the last test restore finished."}
		hooks     = &family{name: "pgbackupgo_webhook_failures_total", kind: "counter", help: "Alerts that could not be delivered."}
	)
	build.add(1, "version", d.opts.Version)

	for _, db := range d.cfg.Databases {
		label := []string{"database", db.Name}
		if s := d.streamer(db.Name); s != nil {
			st := s.Status()
			streaming.add(boolValue(st.State == "streaming"), label...)
			if !st.FlushedTime.IsZero() {
				flushed.add(float64(st.FlushedTime.Unix()), label...)
			}
		}
		d.stats.update(db.Name, func(s *dbStats) {
			succeeded.add(float64(s.succeeded), label...)
			failed.add(float64(s.failed), label...)
			if s.listed {
				backups.add(float64(s.backups), label...)
				for _, typ := range []repo.BackupType{repo.Full, repo.Differential, repo.Incremental} {
					if t := s.last[typ]; !t.IsZero() {
						last.add(float64(t.Unix()), "database", db.Name, "type", string(typ))
					}
				}
			}
			if s.slot != nil {
				held.add(float64(s.slot.Held), label...)
				lost.add(boolValue(s.slot.Lost), label...)
			}
			if s.testRestore != nil {
				restoreOK.add(boolValue(s.testRestore.OK), label...)
				restoreAt.add(float64(s.testRestore.FinishedAt.Unix()), label...)
			}
		})
	}
	d.stats.mu.Lock()
	hooks.add(float64(d.stats.webhookErrors))
	d.stats.mu.Unlock()

	for _, f := range []*family{build, backups, last, succeeded, failed, streaming, flushed, held, lost, restoreOK, restoreAt, hooks} {
		if len(f.samples) == 0 {
			continue
		}
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s\n", f.name, f.help, f.name, f.kind, strings.Join(f.samples, "\n"))
	}
}
