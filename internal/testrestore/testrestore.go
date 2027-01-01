// Package testrestore proves that the newest backup can be brought back: it
// restores it into a temporary directory, starts Postgres on it, waits until
// WAL replay is over, then stops the server and removes everything.
package testrestore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pgserver"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/restore"
)

// dirPrefix names the temporary directories of one database. The separator
// after the name cannot appear in one, so "shop" never matches "shop-eu".
func dirPrefix(db string) string { return "pgbackupgo-testrestore-" + db + "." }

// sweep removes what an earlier run left behind (after kill -9, say). The
// caller holds the test restore lock, so nobody else is using them.
func sweep(tools pgserver.Tools, parent, db string) error {
	entries, err := os.ReadDir(parent)
	if err != nil {
		return err
	}
	var errs []error
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), dirPrefix(db)) {
			continue
		}
		errs = append(errs, remove(tools, filepath.Join(parent, e.Name())))
	}
	return errors.Join(errs...)
}

// remove stops a server that may run in work, then deletes work. If the server
// cannot be stopped, its files are left alone.
func remove(tools pgserver.Tools, work string) error {
	data := filepath.Join(work, "data")
	if _, err := os.Stat(filepath.Join(data, "postmaster.pid")); err == nil {
		if err := pgserver.Stop(tools, data); err != nil {
			return fmt.Errorf("could not stop the test server in %s: %w", work, err)
		}
	}
	return os.RemoveAll(work)
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// Run restores the newest backup of db and returns its ID. binary is this
// program, which Postgres calls back for WAL.
func Run(ctx context.Context, cfg *config.Config, r *repo.Repo, db, binary string, log *slog.Logger) (id string, err error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.TestRestore.Timeout.Duration)
	defer cancel()

	plan, err := restore.MakePlan(ctx, r, db, restore.Target{})
	if err != nil {
		return "", err
	}
	id = plan.Steps[len(plan.Steps)-1].BackupID
	tools := pgserver.Tools{BinDir: cfg.Postgres.BinDir}
	if err := tools.CheckVersion(ctx, plan.PGVersion/10000); err != nil {
		return id, err
	}
	parent := cfg.TestRestore.Dir
	if parent == "" {
		parent = os.TempDir()
	}
	if parent, err = filepath.Abs(parent); err != nil {
		return id, err
	}
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return id, err
	}
	if err := sweep(tools, parent, db); err != nil {
		log.Warn("test restore: old temporary directory left behind", "database", db, "error", err)
	}
	work, err := os.MkdirTemp(parent, dirPrefix(db)+"*")
	if err != nil {
		return id, err
	}
	defer func() {
		if cerr := remove(tools, work); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}()

	data := filepath.Join(work, "data")
	opts := restore.Options{
		TargetDir:      data,
		RestoreCommand: restore.RestoreCommand(binary, cfg.Path(), db),
		Log:            log,
		// Tablespaces must stay inside the temporary directory.
		TablespaceMapping: map[string]string{},
	}
	if cfg.Postgres.BinDir != "" {
		opts.CombineBinary = filepath.Join(cfg.Postgres.BinDir, "pg_combinebackup")
	}
	if err := restore.Execute(ctx, r, plan, opts); err != nil {
		return id, err
	}
	port, err := freePort()
	if err != nil {
		return id, err
	}
	return id, pgserver.Start(ctx, tools, pgserver.Options{
		DataDir: data, Port: port, LogFile: filepath.Join(work, "postgres.log"),
		Timeout: cfg.TestRestore.Timeout.Duration, Test: true,
	})
}
