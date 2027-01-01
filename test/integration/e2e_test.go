//go:build integration

// End-to-end tests against a real Postgres. They start throwaway clusters
// with initdb/pg_ctl, so Postgres 15+ server binaries must be on PATH
// (pg_combinebackup too, for the incremental test, Postgres 17+).
//
//	go test -tags integration ./test/integration -v
package integration

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/himanshusodha/pgbackupgo/internal/backup"
	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/restore"
	"github.com/himanshusodha/pgbackupgo/internal/verify"
	"github.com/himanshusodha/pgbackupgo/internal/wal"
)

// ---------------------------------------------------------------------------
// A throwaway Postgres cluster
// ---------------------------------------------------------------------------

type cluster struct {
	t    *testing.T
	dir  string
	port int
	url  string
}

func requireTools(t *testing.T, tools ...string) {
	for _, tool := range tools {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not on PATH; install Postgres server binaries to run integration tests", tool)
		}
	}
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func run(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return string(out)
}

// startCluster runs initdb and starts Postgres on a free TCP port
// (no Unix socket: macOS temp paths are too long for one).
func startCluster(t *testing.T) *cluster {
	t.Helper()
	requireTools(t, "initdb", "pg_ctl")
	dir := filepath.Join(t.TempDir(), "data")
	run(t, "initdb", "-D", dir, "-U", "postgres", "--auth=trust", "-E", "UTF8")

	c := &cluster{t: t, dir: dir, port: freePort(t)}
	c.url = fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", c.port)
	appendFile(t, filepath.Join(dir, "postgresql.conf"), fmt.Sprintf(`
port = %d
listen_addresses = '127.0.0.1'
unix_socket_directories = ''
wal_level = replica
max_wal_senders = 10
summarize_wal = on
fsync = off
`, c.port))
	os.WriteFile(filepath.Join(dir, "pg_hba.conf"), []byte(
		"host all all 127.0.0.1/32 trust\nhost replication all 127.0.0.1/32 trust\n"), 0o600)
	c.start(c.port)
	return c
}

// start launches Postgres on dir at port and stops it when the test ends.
func (c *cluster) start(port int) {
	c.t.Helper()
	run(c.t, "pg_ctl", "-D", c.dir, "-o", fmt.Sprintf("-p %d", port), "-l", c.dir+".log", "-w", "-t", "120", "start")
	c.t.Cleanup(func() { exec.Command("pg_ctl", "-D", c.dir, "-m", "immediate", "stop").Run() })
}

func appendFile(t *testing.T, path, text string) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.WriteString(text)
}

// sql runs a query and returns the first column of the first row.
func sql(t *testing.T, url, query string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgconn.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(ctx)
	results, err := conn.Exec(ctx, query).ReadAll()
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	last := results[len(results)-1]
	if len(last.Rows) == 0 {
		return ""
	}
	return string(last.Rows[0][0])
}

// ---------------------------------------------------------------------------
// pgbackupgo setup for a test
// ---------------------------------------------------------------------------

type env struct {
	cfg    *config.Config
	repo   *repo.Repo
	db     config.Database
	binary string
}

// newEnv writes a config file and builds the pgbackupgo binary (needed as
// restore_command when the restored Postgres fetches WAL).
func newEnv(t *testing.T, c *cluster) *env {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "pgbackupgo")
	run(t, "go", "build", "-o", binary, "../../cmd/pgbackupgo")

	key := make([]byte, 32)
	rand.Read(key)
	cfgPath := filepath.Join(dir, "pgbackupgo.toml")
	os.WriteFile(cfgPath, []byte(fmt.Sprintf(`
[repo]
path = %q
encryption_key = %q

[backup]
chunk_size_mb = 1   # small chunks: exercise multi-chunk archives
workers = 4

[[database]]
name = "shop"
url = %q
partial_flush = "1s"
`, filepath.Join(dir, "repo"), base64.StdEncoding.EncodeToString(key), c.url)), 0o600)

	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	r, err := repo.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &env{cfg: cfg, repo: r, db: cfg.Databases[0], binary: binary}
}

func (e *env) backup(t *testing.T, typ repo.BackupType) *repo.Backup {
	t.Helper()
	b, err := backup.Run(context.Background(), e.repo, e.db, backup.Options{Type: typ, FastCheckpoint: true})
	if err != nil {
		t.Fatalf("%s backup: %v", typ, err)
	}
	return b
}

// restoreAndStart restores to target into a new directory, starts it, and
// waits until recovery finished. Returns a URL for the restored database.
func (e *env) restoreAndStart(t *testing.T, target restore.Target) (string, *restore.Plan) {
	t.Helper()
	ctx := context.Background()
	plan, err := restore.MakePlan(ctx, e.repo, "shop", target)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	dir := filepath.Join(t.TempDir(), "restored")
	err = restore.Execute(ctx, e.repo, plan, restore.Options{
		TargetDir:      dir,
		RestoreCommand: restore.RestoreCommand(e.binary, e.cfg.Path(), "shop"),
	})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}

	restored := &cluster{t: t, dir: dir, port: freePort(t)}
	restored.start(restored.port)
	url := fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", restored.port)

	// Wait until WAL replay finished and the database was promoted.
	deadline := time.Now().Add(2 * time.Minute)
	for sql(t, url, "SELECT pg_is_in_recovery()") != "f" {
		if time.Now().After(deadline) {
			log, _ := os.ReadFile(dir + ".log")
			t.Fatalf("restored database still in recovery:\n%s", log)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return url, plan
}

// serverTime reads "now" from Postgres, so the target uses the server's clock.
func serverTime(t *testing.T, url string) time.Time {
	secs, err := strconv.ParseFloat(sql(t, url, "SELECT extract(epoch FROM clock_timestamp())::text"), 64)
	if err != nil {
		t.Fatal(err)
	}
	return time.Unix(0, int64(secs*float64(time.Second))).UTC()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestPointInTimeRestore is the core promise: drop a table, restore to one
// moment before the drop, and the data is back.
func TestPointInTimeRestore(t *testing.T) {
	c := startCluster(t)
	e := newEnv(t, c)
	ctx, cancel := context.WithCancel(context.Background())

	// Doctor through the real binary: no failed checks (warnings are fine).
	run(t, e.binary, "--config", e.cfg.Path(), "doctor", "shop")

	// Stream WAL in the background, as `pgbackupgo run` does.
	streamer := wal.NewStreamer(e.repo, e.db, nil)
	stopped := make(chan struct{})
	go func() { streamer.Run(ctx); close(stopped) }()
	for deadline := time.Now().Add(30 * time.Second); streamer.Status().State != "streaming"; {
		if time.Now().After(deadline) {
			t.Fatalf("streamer never started: %+v", streamer.Status())
		}
		time.Sleep(100 * time.Millisecond)
	}

	sql(t, c.url, `CREATE TABLE items (id int PRIMARY KEY, note text);
		INSERT INTO items SELECT g, repeat('x', 200) FROM generate_series(1, 5000) g`)
	full := e.backup(t, repo.Full)
	if len(full.Archives) < 2 {
		t.Fatalf("expected base.tar and backup_manifest, got %+v", full.Archives)
	}

	// More work after the backup: this must come back from WAL, not the backup.
	sql(t, c.url, `INSERT INTO items SELECT g, 'after backup' FROM generate_series(5001, 10000) g`)
	time.Sleep(1500 * time.Millisecond)
	target := serverTime(t, c.url)
	time.Sleep(1500 * time.Millisecond)

	// The mistake.
	sql(t, c.url, `DROP TABLE items`)
	endLSN, _ := repo.ParseLSN(sql(t, c.url, "SELECT pg_current_wal_lsn()::text"))

	// Wait until the streamer has stored WAL past the drop.
	for deadline := time.Now().Add(30 * time.Second); ; {
		st, _ := e.repo.LoadStatus(context.Background(), "shop")
		if st != nil {
			if flushed, _ := repo.ParseLSN(st.FlushedLSN); flushed >= endLSN {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("WAL not stored in time: %+v", st)
		}
		time.Sleep(200 * time.Millisecond)
	}
	cancel()
	<-stopped

	// The repository must check out, deeply.
	rep, err := verify.Run(context.Background(), e.repo, "shop", true)
	if err != nil || !rep.OK {
		t.Fatalf("verify: %+v %v", rep, err)
	}

	// Restore to the moment before the drop.
	url, plan := e.restoreAndStart(t, restore.Target{Time: target})
	if len(plan.Steps) != 1 || plan.Steps[0].BackupID != full.ID {
		t.Fatalf("plan steps = %+v", plan.Steps)
	}
	if got := sql(t, url, "SELECT count(*) FROM items"); got != "10000" {
		t.Fatalf("restored rows = %s, want 10000", got)
	}
	if got := sql(t, url, "SELECT count(*) FROM items WHERE note = 'after backup'"); got != "5000" {
		t.Fatalf("rows written after the backup = %s, want 5000 (replayed from WAL)", got)
	}
	// The restored database is writable (promoted).
	sql(t, url, "INSERT INTO items VALUES (10001, 'written after restore')")

	// The original is untouched: the table is still gone there.
	if got := sql(t, c.url, "SELECT count(*) FROM pg_class WHERE relname = 'items'"); got != "0" {
		t.Fatal("original database was modified by the restore")
	}
}

// TestIncrementalAndDifferentialRestore checks a full → incr → incr chain
// and a full → diff chain, merged by pg_combinebackup (Postgres 17+).
// Each backup carries the WAL it needs, so this works without streaming.
func TestIncrementalAndDifferentialRestore(t *testing.T) {
	requireTools(t, "pg_combinebackup")
	c := startCluster(t)
	if v, _ := strconv.Atoi(sql(t, c.url, "SHOW server_version_num")); v < 170000 {
		t.Skip("incremental backups need Postgres 17+")
	}
	e := newEnv(t, c)

	sql(t, c.url, `CREATE TABLE t (id int); INSERT INTO t SELECT generate_series(1, 10)`)
	full := e.backup(t, repo.Full)
	sql(t, c.url, `INSERT INTO t SELECT generate_series(11, 110)`)
	incr1 := e.backup(t, repo.Incremental)
	sql(t, c.url, `INSERT INTO t SELECT generate_series(111, 160)`)
	incr2 := e.backup(t, repo.Incremental)

	if incr1.Parent != full.ID || incr2.Parent != incr1.ID {
		t.Fatalf("chain parents: incr1→%s incr2→%s", incr1.Parent, incr2.Parent)
	}
	if incr2.Size() >= full.Size() {
		t.Errorf("incremental (%d bytes) should be smaller than full (%d bytes)", incr2.Size(), full.Size())
	}

	url, plan := e.restoreAndStart(t, restore.Target{})
	if len(plan.Steps) != 3 || !plan.NeedsCombine {
		t.Fatalf("plan = %+v", plan.Steps)
	}
	if got := sql(t, url, "SELECT count(*) FROM t"); got != "160" {
		t.Fatalf("after full+incr+incr: %s rows, want 160", got)
	}

	// A differential builds on the full backup, skipping the incrementals.
	sql(t, c.url, `INSERT INTO t SELECT generate_series(161, 200)`)
	diff := e.backup(t, repo.Differential)
	if diff.Parent != full.ID {
		t.Fatalf("differential parent = %s, want %s", diff.Parent, full.ID)
	}
	url, plan = e.restoreAndStart(t, restore.Target{})
	if len(plan.Steps) != 2 {
		t.Fatalf("plan = %+v", plan.Steps)
	}
	if got := sql(t, url, "SELECT count(*) FROM t"); got != "200" {
		t.Fatalf("after full+diff: %s rows, want 200", got)
	}
}
