package daemon

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/lock"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

func TestWALAlert(t *testing.T) {
	const limit = 100 << 20
	st := &walState{}
	steps := []struct {
		after time.Duration
		usage pg.SlotUsage
		want  string
	}{
		{0, pg.SlotUsage{Held: 10 << 20}, ""},
		{time.Minute, pg.SlotUsage{Held: 200 << 20}, "wal_lag"},
		{2 * time.Minute, pg.SlotUsage{Held: 300 << 20}, ""}, // no repeat yet
		{2 * time.Hour, pg.SlotUsage{Held: 300 << 20}, "wal_lag"},
		{3 * time.Hour, pg.SlotUsage{Held: 1 << 20}, "wal_ok"},
		{4 * time.Hour, pg.SlotUsage{Held: 1 << 20}, ""},
		{5 * time.Hour, pg.SlotUsage{Lost: true}, "wal_lost"},
	}
	for i, s := range steps {
		if got, _ := walAlert(s.usage, limit, st, now.Add(s.after)); got != s.want {
			t.Errorf("step %d: %q, want %q", i, got, s.want)
		}
	}
}

func TestMetrics(t *testing.T) {
	d, _ := newTestDaemon(t, "secret")
	d.stats.setBackups("shop", []repo.Backup{{Type: repo.Full, StopTime: now}})
	d.stats.backupDone("shop", errors.New("boom"))
	d.stats.setSlot("shop", &pg.SlotUsage{Exists: true, Held: 42})
	d.stats.setTestRestore("shop", repo.TestRestore{OK: true, FinishedAt: now})
	h := d.Handler(context.Background())

	if code, _, _ := do(t, h, "GET", "/metrics", "", ""); code != 401 {
		t.Fatalf("no token = %d, want 401", code)
	}
	code, _, raw := do(t, h, "GET", "/metrics", "", "secret")
	if code != 200 {
		t.Fatalf("metrics = %d", code)
	}
	for _, want := range []string{
		`pgbackupgo_backups{database="shop"} 1`,
		`pgbackupgo_last_backup_timestamp_seconds{database="shop",type="full"} `,
		`pgbackupgo_backup_failures_total{database="shop"} 1`,
		`pgbackupgo_slot_held_bytes{database="shop"} 42`,
		`pgbackupgo_test_restore_success{database="shop"} 1`,
		"# TYPE pgbackupgo_backup_failures_total counter",
		"pgbackupgo_webhook_failures_total 0",
	} {
		if !strings.Contains(raw, want) {
			t.Errorf("missing %q in\n%s", want, raw)
		}
	}
}

// hook collects the alerts a daemon sends.
func hook(t *testing.T, d *Daemon) func() []string {
	t.Helper()
	var mu sync.Mutex
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(body))
	}))
	t.Cleanup(srv.Close)
	d.cfg.Alerts.WebhookURL = srv.URL
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), got...)
	}
}

func TestFailedBackupAlerts(t *testing.T) {
	d, _ := newTestDaemon(t, "")
	alerts := hook(t, d)
	if _, err := d.startBackup(context.Background(), d.cfg.Databases[0], repo.Full, false, nil); err != nil {
		t.Fatal(err)
	}
	d.jobs.Wait()
	if got := alerts(); len(got) != 1 || !strings.Contains(got[0], `"event":"backup_failed"`) {
		t.Fatalf("alerts = %v", got)
	}
}

func TestBackupRespectsRepositoryLock(t *testing.T) {
	d, r := newTestDaemon(t, "")
	ctx := context.Background()
	db := d.cfg.Databases[0]
	other, _, err := lock.Acquire(ctx, r.Store, lock.Prefix("shop"), "manual backup", lock.Options{})
	if err != nil {
		t.Fatal(err)
	}
	h := d.Handler(ctx)
	if code, _, raw := do(t, h, "POST", "/api/v1/databases/shop/backups", `{}`, ""); code != 409 {
		t.Fatalf("backup while locked = %d %s", code, raw)
	}
	// Reading never needs the lock.
	if code, _, _ := do(t, h, "GET", "/api/v1/databases/shop/restore-points", "", ""); code != 200 {
		t.Fatalf("restore-points while locked = %d", code)
	}
	other.Release()

	// Another daemon took the backup while we were waiting: not taken twice.
	r.SaveBackup(ctx, &repo.Backup{ID: "x", Database: "shop", Type: repo.Full, StartTime: time.Now()})
	if _, err := d.startBackup(ctx, db, repo.Full, true, nil); !errors.Is(err, errNotDue) {
		t.Fatalf("err = %v, want errNotDue", err)
	}
	again, _, err := lock.Acquire(ctx, r.Store, lock.Prefix("shop"), "check", lock.Options{})
	if err != nil {
		t.Fatalf("lock left behind: %v", err)
	}
	again.Release()
}

func TestTestRestoreSchedule(t *testing.T) {
	d, r := newTestDaemon(t, "")
	alerts := hook(t, d)
	ctx := context.Background()
	d.cfg.TestRestore.Every.Duration = time.Hour
	d.cfg.TestRestore.Timeout.Duration = time.Minute
	d.cfg.Postgres.BinDir = t.TempDir() // no Postgres programs there

	if d.testRestore(ctx, "shop") {
		t.Fatal("ran without a backup")
	}
	r.SaveBackup(ctx, &repo.Backup{ID: "20270101T020000F", Database: "shop", Type: repo.Full,
		StopTime: time.Date(2027, 1, 1, 2, 0, 0, 0, time.UTC), PGVersion: 170000})
	if !d.testRestore(ctx, "shop") {
		t.Fatal("did not run")
	}
	last, err := r.LoadTestRestore(ctx, "shop")
	if err != nil || last == nil || last.OK || last.Error == "" {
		t.Fatalf("saved result = %+v %v", last, err)
	}
	if got := alerts(); len(got) != 1 || !strings.Contains(got[0], "test_restore_failed") {
		t.Fatalf("alerts = %v", got)
	}
	// Remembered in the repository: a restart does not run it again.
	if d.testRestore(ctx, "shop") {
		t.Fatal("ran again before the interval passed")
	}
}
