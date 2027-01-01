//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/pgserver"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/restore"
	"github.com/himanshusodha/pgbackupgo/internal/testrestore"
)

// TestTablespaceRestoreAndStart covers tablespaces (full and, on 17+, a
// chain), starting the copy, and the removal of the restore settings.
func TestTablespaceRestoreAndStart(t *testing.T) {
	requireTools(t, "initdb", "pg_ctl", "pg_controldata")
	c := startCluster(t)
	e := newEnv(t, c)
	space := t.TempDir()
	sql(t, c.url, fmt.Sprintf(`CREATE TABLESPACE extra LOCATION '%s'`, space))
	sql(t, c.url, `CREATE TABLE t (id int) TABLESPACE extra; INSERT INTO t SELECT generate_series(1, 100)`)
	e.backup(t, repo.Full)
	want := "100"
	if v, _ := strconv.Atoi(sql(t, c.url, "SHOW server_version_num")); v >= 170000 {
		sql(t, c.url, `INSERT INTO t SELECT generate_series(101, 150)`)
		e.backup(t, repo.Incremental)
		want = "150"
	}

	ctx := context.Background()
	plan, err := restore.MakePlan(ctx, e.repo, "shop", restore.Target{})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "restored")
	moved := filepath.Join(t.TempDir(), "moved-space")
	err = restore.Execute(ctx, e.repo, plan, restore.Options{
		TargetDir:          dir,
		RestoreCommand:     restore.RestoreCommand(e.binary, e.cfg.Path(), "shop"),
		RecoveryEndCommand: restore.RecoveryEndCommand(e.binary),
		TablespaceMapping:  map[string]string{space: moved},
	})
	if err != nil {
		t.Fatal(err)
	}
	port := freePort(t)
	tools := pgserver.Tools{}
	t.Cleanup(func() { pgserver.Stop(tools, dir) })
	err = pgserver.Start(ctx, tools, pgserver.Options{DataDir: dir, Port: port,
		LogFile: filepath.Join(dir, "restore.log"), Timeout: 2 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	url := fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", port)
	if got := sql(t, url, "SELECT count(*) FROM t"); got != want {
		t.Fatalf("rows = %s, want %s", got, want)
	}
	if got := sql(t, url, "SELECT pg_tablespace_location(oid) FROM pg_tablespace WHERE spcname = 'extra'"); got != moved {
		t.Fatalf("restored tablespace is at %s, want %s", got, moved)
	}
	// recovery_end_command removed the restore settings.
	conf, err := os.ReadFile(filepath.Join(dir, "postgresql.auto.conf"))
	if err != nil || strings.Contains(string(conf), "restore_command") {
		t.Fatalf("restore settings left behind: %s %v", conf, err)
	}
}

func TestTestRestore(t *testing.T) {
	requireTools(t, "initdb", "pg_ctl", "pg_controldata")
	c := startCluster(t)
	e := newEnv(t, c)
	sql(t, c.url, `CREATE TABLE t (id int)`)
	full := e.backup(t, repo.Full)
	e.cfg.TestRestore.Dir = t.TempDir()

	id, err := testrestore.Run(context.Background(), e.cfg, e.repo, "shop", e.binary, nil)
	if err != nil || id != full.ID {
		t.Fatalf("test restore of %s: %s %v", full.ID, id, err)
	}
	if left, _ := os.ReadDir(e.cfg.TestRestore.Dir); len(left) != 0 {
		t.Fatalf("temporary files left: %v", left)
	}
}

func TestBackupFromStandby(t *testing.T) {
	requireTools(t, "initdb", "pg_ctl", "pg_basebackup")
	primary := startCluster(t)
	sql(t, primary.url, `CREATE TABLE t (id int); INSERT INTO t SELECT generate_series(1, 10)`)
	standby := &cluster{t: t, dir: filepath.Join(t.TempDir(), "standby"), port: freePort(t)}
	run(t, "pg_basebackup", "-D", standby.dir, "-d", primary.url, "-R", "-c", "fast")
	standby.start(standby.port)
	standby.url = fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", standby.port)

	e := newEnv(t, standby)
	e.backup(t, repo.Full)
	url, _ := e.restoreAndStart(t, restore.Target{})
	if got := sql(t, url, "SELECT count(*) FROM t"); got != "10" {
		t.Fatalf("rows = %s, want 10", got)
	}
}

func TestSlotUsageAndDrop(t *testing.T) {
	c := startCluster(t)
	ctx := context.Background()
	conn, err := pg.ConnectReplication(ctx, c.url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := pg.EnsureSlot(ctx, conn, "held"); err != nil {
		t.Fatal(err)
	}
	sql(t, c.url, `CREATE TABLE t AS SELECT generate_series(1, 100000) g`)
	u, err := pg.MeasureSlot(ctx, c.url, "held")
	if err != nil || !u.Exists || u.Held == 0 {
		t.Fatalf("usage = %+v %v", u, err)
	}

	// A slot that is being streamed from cannot be dropped.
	streaming, err := pg.ConnectReplication(ctx, c.url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Query(ctx, conn, "CREATE_REPLICATION_SLOT busy TEMPORARY PHYSICAL RESERVE_WAL"); err != nil {
		t.Fatal(err)
	}
	defer streaming.Close(ctx)
	if err := pg.DropSlot(ctx, streaming, "busy"); !errors.Is(err, pg.ErrSlotActive) {
		t.Fatalf("drop of a slot in use: %v", err)
	}
	if err := pg.DropSlot(ctx, streaming, "held"); err != nil {
		t.Fatal(err)
	}
}
