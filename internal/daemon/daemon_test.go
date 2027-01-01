package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

var now = time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC)

func ago(d time.Duration) time.Time { return now.Add(-d) }

func dbWith(full, diff, incr time.Duration) config.Database {
	return config.Database{Name: "shop",
		FullEvery: config.Duration{Duration: full},
		DiffEvery: config.Duration{Duration: diff},
		IncrEvery: config.Duration{Duration: incr}}
}

func TestNextBackup(t *testing.T) {
	week, day, six := 168*time.Hour, 24*time.Hour, 6*time.Hour
	db := dbWith(week, day, six)

	cases := []struct {
		name    string
		backups []repo.Backup
		want    repo.BackupType // "" = nothing due
	}{
		{"nothing yet", nil, repo.Full},
		{"fresh full", []repo.Backup{{Type: repo.Full, StartTime: ago(time.Hour)}}, ""},
		{"incr due", []repo.Backup{{Type: repo.Full, StartTime: ago(7 * time.Hour)}}, repo.Incremental},
		{"diff due", []repo.Backup{
			{Type: repo.Full, StartTime: ago(25 * time.Hour)},
			{Type: repo.Incremental, StartTime: ago(time.Hour)},
		}, repo.Differential},
		{"full due", []repo.Backup{
			{Type: repo.Full, StartTime: ago(8 * day)},
			{Type: repo.Differential, StartTime: ago(time.Hour)},
		}, repo.Full},
	}
	for _, c := range cases {
		got, due := nextBackup(now, c.backups, db)
		if (c.want == "") == due || got != c.want {
			t.Errorf("%s: got %q due=%v, want %q", c.name, got, due, c.want)
		}
	}

	// No schedule: never due, even without backups.
	if _, due := nextBackup(now, nil, dbWith(0, 0, 0)); due {
		t.Error("unscheduled database should never be due")
	}
	// Only full backups scheduled.
	fullOnly := dbWith(day, 0, 0)
	if _, due := nextBackup(now, []repo.Backup{{Type: repo.Full, StartTime: ago(time.Hour)}}, fullOnly); due {
		t.Error("full-only schedule: nothing should be due after an hour")
	}
}

func TestJobsExclusive(t *testing.T) {
	jobs := NewJobs()
	release := make(chan struct{})
	ctx := context.Background()

	job, err := jobs.Start(ctx, "backup", "shop", true, func(context.Context) (any, error) {
		<-release
		return "done", nil
	})
	if err != nil || job.State != "running" {
		t.Fatalf("start: %+v %v", job, err)
	}
	if _, err := jobs.Start(ctx, "restore", "shop", true, nil); !errors.Is(err, ErrBusy) {
		t.Fatalf("second exclusive job: err = %v, want ErrBusy", err)
	}
	// Other databases and non-exclusive jobs are not blocked.
	if _, err := jobs.Start(ctx, "verify", "shop", false, func(context.Context) (any, error) { return nil, errors.New("boom") }); err != nil {
		t.Fatal(err)
	}
	close(release)
	jobs.Wait()

	got, _ := jobs.Get(job.ID)
	if got.State != "succeeded" || got.Result != "done" || got.FinishedAt == nil {
		t.Fatalf("finished job = %+v", got)
	}
	list := jobs.List()
	if len(list) != 2 || list[0].State != "failed" || list[0].Error != "boom" {
		t.Fatalf("list = %+v", list)
	}
	if jobs.Busy("shop") {
		t.Fatal("database should be free again")
	}
}

// newTestDaemon builds a daemon over a temp repo with one configured
// database. No Postgres is needed: Run is never called.
func newTestDaemon(t *testing.T, token string) (*Daemon, *repo.Repo) {
	t.Helper()
	cfg, err := config.Parse([]byte(`
[repo]
path = "` + t.TempDir() + `"
[api]
token = "` + token + `"
[[database]]
name = "shop"
url = "postgres://u@127.0.0.1:1/postgres"
full_every = "24h"
`))
	if err != nil {
		t.Fatal(err)
	}
	store, _ := storage.NewLocal(cfg.Repo.Path)
	codec, _ := pipeline.NewCodec(nil)
	r := &repo.Repo{Store: store, Codec: codec, ChunkSize: 1 << 20, Workers: 2}
	return New(cfg, r, Options{}), r
}

func do(t *testing.T, h http.Handler, method, path, body, token string) (int, map[string]any, string) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	raw, _ := io.ReadAll(rec.Body)
	var obj map[string]any
	json.Unmarshal(raw, &obj)
	return rec.Code, obj, string(raw)
}

func TestAPIAuthAndHealth(t *testing.T) {
	d, _ := newTestDaemon(t, "secret")
	h := d.Handler(context.Background())

	if code, _, _ := do(t, h, "GET", "/healthz", "", ""); code != 200 {
		t.Fatalf("healthz = %d", code)
	}
	if code, _, _ := do(t, h, "GET", "/api/v1/databases", "", ""); code != 401 {
		t.Fatalf("no token = %d, want 401", code)
	}
	if code, _, _ := do(t, h, "GET", "/api/v1/databases", "", "wrong"); code != 401 {
		t.Fatalf("wrong token = %d, want 401", code)
	}
	code, _, raw := do(t, h, "GET", "/api/v1/databases", "", "secret")
	if code != 200 || !strings.Contains(raw, `"name": "shop"`) {
		t.Fatalf("databases = %d %s", code, raw)
	}
}

func TestAPIBackupsAndRestorePlan(t *testing.T) {
	d, r := newTestDaemon(t, "")
	h := d.Handler(context.Background())
	ctx := context.Background()

	// Empty list is [] not null.
	if code, _, raw := do(t, h, "GET", "/api/v1/databases/shop/backups", "", ""); code != 200 || strings.TrimSpace(raw) != "[]" {
		t.Fatalf("empty backups = %d %s", code, raw)
	}

	stop := time.Date(2027, 1, 1, 2, 0, 0, 0, time.UTC)
	r.SaveBackup(ctx, &repo.Backup{ID: "20270101T020000F", Database: "shop", Type: repo.Full, StopTime: stop, PGVersion: 170000})
	r.SaveStatus(ctx, "shop", repo.WALStatus{FlushedTime: stop.Add(10 * time.Hour)})

	if _, _, raw := do(t, h, "GET", "/api/v1/databases/shop/backups", "", ""); !strings.Contains(raw, "20270101T020000F") {
		t.Fatalf("backups = %s", raw)
	}
	code, obj, _ := do(t, h, "GET", "/api/v1/databases/shop/restore-points", "", "")
	if code != 200 || obj["latest"] == nil {
		t.Fatalf("restore-points = %d %v", code, obj)
	}

	code, obj, _ = do(t, h, "POST", "/api/v1/databases/shop/restore-plan", `{"time":"2027-01-01T05:00:00Z"}`, "")
	if code != 200 || obj["steps"] == nil {
		t.Fatalf("plan = %d %v", code, obj)
	}
	code, obj, _ = do(t, h, "POST", "/api/v1/databases/shop/restore-plan", `{"time":"2026-12-01T00:00:00Z"}`, "")
	if code != 422 || !strings.Contains(obj["error"].(string), "earliest") {
		t.Fatalf("too-early plan = %d %v", code, obj)
	}
}

func TestAPIErrors(t *testing.T) {
	d, _ := newTestDaemon(t, "")
	h := d.Handler(context.Background())

	cases := []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/api/v1/databases/nope/backups", "", 404},
		{"POST", "/api/v1/databases/shop/backups", `{"type":"weekly"}`, 400},
		{"POST", "/api/v1/databases/shop/backups", `not json`, 400},
		{"POST", "/api/v1/databases/shop/restore-plan", `{"time":"yesterday"}`, 400},
		{"POST", "/api/v1/databases/shop/restore-plan", `{"time":"2027-01-01T00:00:00Z","name":"x"}`, 400},
		{"POST", "/api/v1/databases/shop/restore", `{}`, 400},
		{"GET", "/api/v1/jobs/unknown", "", 404},
	}
	for _, c := range cases {
		if code, _, raw := do(t, h, c.method, c.path, c.body, ""); code != c.want {
			t.Errorf("%s %s %s = %d (%s), want %d", c.method, c.path, c.body, code, raw, c.want)
		}
	}
}

func TestAPIBackupJobFailsCleanly(t *testing.T) {
	d, _ := newTestDaemon(t, "")
	h := d.Handler(context.Background())

	// The database URL points at a closed port, so the job starts and fails.
	code, obj, _ := do(t, h, "POST", "/api/v1/databases/shop/backups", `{"type":"full"}`, "")
	if code != 202 || obj["id"] == nil {
		t.Fatalf("start backup = %d %v", code, obj)
	}
	d.jobs.Wait()
	_, job, _ := do(t, h, "GET", "/api/v1/jobs/"+obj["id"].(string), "", "")
	if job["state"] != "failed" || job["error"] == "" {
		t.Fatalf("job = %v", job)
	}
	if _, _, raw := do(t, h, "GET", "/api/v1/jobs", "", ""); !strings.Contains(raw, obj["id"].(string)) {
		t.Fatalf("jobs list = %s", raw)
	}
}
