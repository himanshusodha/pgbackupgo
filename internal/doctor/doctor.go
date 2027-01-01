// Package doctor checks that a database and the repository are ready for
// backups, and prints the setup steps a user runs once on their server.
//
// Every failed check says how to fix it, so "it doesn't work" turns into a
// specific line to paste.
package doctor

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/pgserver"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

// Status of one check.
const (
	OK   = "ok"
	Warn = "warn" // works, but something should be improved
	Fail = "fail" // backups will not work until this is fixed
)

// Check is one line of the doctor's report.
type Check struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
	Fix    string `json:"fix,omitempty"`
}

// Passed reports whether no check failed.
func Passed(checks []Check) bool {
	for _, c := range checks {
		if c.Status == Fail {
			return false
		}
	}
	return true
}

// CheckDatabase connects to db and checks its settings.
func CheckDatabase(ctx context.Context, db config.Database) []Check {
	var checks []Check
	add := func(name, status, detail, fix string) {
		checks = append(checks, Check{Name: name, Status: status, Detail: detail, Fix: fix})
	}

	conn, err := pg.ConnectReplication(ctx, db.URL)
	if err != nil {
		add("replication connection", Fail, err.Error(),
			"create a role WITH LOGIN REPLICATION and allow it in pg_hba.conf: see `pgbackupgo setup "+db.Name+"`")
		return checks
	}
	defer conn.Close(context.Background())

	info, err := pg.Identify(ctx, conn)
	if err != nil {
		add("replication connection", Fail, err.Error(), "the role needs the REPLICATION attribute")
		return checks
	}
	add("replication connection", OK, "connected, system id "+info.SystemID, "")

	major := info.ServerVersion / 10000
	switch {
	case info.ServerVersion < pg.MinVersion:
		add("postgres version", Fail, fmt.Sprintf("Postgres %d", major), "pgbackupgo needs Postgres 15 or newer")
		return checks
	case info.ServerVersion < pg.IncrementalVersion:
		add("postgres version", Warn, fmt.Sprintf("Postgres %d: full backups only", major),
			"differential and incremental backups need Postgres 17+")
	default:
		add("postgres version", OK, fmt.Sprintf("Postgres %d", major), "")
	}

	show := func(name string) string {
		v, err := pg.Show(ctx, conn, name)
		if err != nil {
			return ""
		}
		return v
	}

	if lvl := show("wal_level"); lvl == "replica" || lvl == "logical" {
		add("wal_level", OK, lvl, "")
	} else {
		add("wal_level", Fail, lvl, "ALTER SYSTEM SET wal_level = replica; then restart Postgres")
	}

	if n, _ := strconv.Atoi(show("max_wal_senders")); n > 0 {
		add("max_wal_senders", OK, strconv.Itoa(n), "")
	} else {
		add("max_wal_senders", Fail, "0", "ALTER SYSTEM SET max_wal_senders = 10; then restart Postgres")
	}

	if info.ServerVersion >= pg.IncrementalVersion {
		if show("summarize_wal") == "on" {
			add("summarize_wal", OK, "on", "")
		} else {
			add("summarize_wal", Warn, "off: differential/incremental backups unavailable",
				"ALTER SYSTEM SET summarize_wal = on; SELECT pg_reload_conf();")
		}
	}

	// Without a cap, a stopped pgbackupgo lets the slot hold WAL forever
	// and the database server's disk eventually fills up.
	if keep := show("max_slot_wal_keep_size"); keep == "-1" || keep == "" {
		add("max_slot_wal_keep_size", Warn, "unlimited: if pgbackupgo stops for a long time, WAL piles up on the server",
			"ALTER SYSTEM SET max_slot_wal_keep_size = '50GB'; SELECT pg_reload_conf();  (pick a size your disk can hold)")
	} else {
		add("max_slot_wal_keep_size", OK, keep, "")
	}

	checks = append(checks, slotCheck(ctx, conn, db))
	if pg.IsStandby(conn) {
		checks = append(checks, standbyChecks(info.ServerVersion, show("full_page_writes"))...)
	}
	return checks
}

// standbyChecks says what works when the URL points at a hot standby.
func standbyChecks(version int, fullPageWrites string) []Check {
	works := "full backups and WAL streaming"
	if version >= pg.IncrementalVersion {
		works += "; diff/incr need summarize_wal = on on this standby"
	}
	checks := []Check{{Name: "standby", Status: Warn,
		Detail: "backing up from a standby: " + works + ". A backup fails if the standby is promoted while it runs",
		Fix:    "`mark` (named restore points) only works against the primary; keep full_page_writes on there"}}
	if fullPageWrites == "off" {
		checks = append(checks, Check{Name: "full_page_writes", Status: Fail, Detail: "off: backups from a standby are refused",
			Fix: "ALTER SYSTEM SET full_page_writes = on; on the primary, then reload both"})
	}
	return checks
}

// CheckConfig looks at settings that only matter later, during a restore.
func CheckConfig(ctx context.Context, cfg *config.Config) []Check {
	var checks []Check
	if env := cfg.EnvSecrets(); len(env) > 0 {
		checks = append(checks, Check{Name: "restore secrets", Status: Warn,
			Detail: "only in the environment: " + strings.Join(env, ", "),
			Fix:    "Postgres needs them too while restoring; or use repo.encryption_key_file and repo.s3.*_key_file"})
	}
	if cfg.TestRestore.Every.Duration > 0 {
		c := Check{Name: "test restore", Status: OK, Detail: "every " + cfg.TestRestore.Every.String()}
		for _, tool := range []string{"pg_ctl", "pg_controldata"} {
			if _, err := (pgserver.Tools{BinDir: cfg.Postgres.BinDir}).Path(tool); err != nil {
				c = Check{Name: "test restore", Status: Fail, Detail: err.Error(), Fix: "install Postgres or set postgres.bin_dir"}
			}
		}
		checks = append(checks, c)
	}
	return checks
}

func slotCheck(ctx context.Context, conn *pgconn.PgConn, db config.Database) Check {
	slot, err := pg.ReadSlot(ctx, conn, db.Slot)
	switch {
	case err != nil:
		return Check{Name: "replication slot", Status: Warn, Detail: err.Error()}
	case !slot.Exists:
		return Check{Name: "replication slot", Status: OK, Detail: db.Slot + " will be created when WAL streaming starts"}
	default:
		return Check{Name: "replication slot", Status: OK, Detail: fmt.Sprintf("%s exists, restart_lsn %s", db.Slot, repo.FormatLSN(slot.RestartLSN))}
	}
}

// CheckRepo writes, reads and deletes a test object in the repository.
func CheckRepo(ctx context.Context, r *repo.Repo) []Check {
	key := fmt.Sprintf("doctor/check-%d", time.Now().UnixNano())
	payload := []byte("pgbackupgo doctor")
	var checks []Check

	stored, err := r.Codec.Encode(payload)
	if err == nil {
		err = r.Store.Put(ctx, key, stored)
	}
	if err == nil {
		var back []byte
		if back, err = r.Store.Get(ctx, key); err == nil {
			var plain []byte
			if plain, err = r.Codec.Decode(back); err == nil && string(plain) != string(payload) {
				err = fmt.Errorf("read back different data")
			}
		}
		if derr := r.Store.Delete(ctx, key); err == nil {
			err = derr
		}
	}
	if err != nil {
		checks = append(checks, Check{Name: "repository", Status: Fail, Detail: err.Error(),
			Fix: "check repo settings and permissions in the config file"})
	} else {
		checks = append(checks, Check{Name: "repository", Status: OK, Detail: "write, read and delete work"})
	}

	if r.Codec.Encrypted() {
		checks = append(checks, Check{Name: "encryption", Status: OK, Detail: "AES-256-GCM"})
	} else {
		checks = append(checks, Check{Name: "encryption", Status: Warn, Detail: "backups are not encrypted",
			Fix: "set repo.encryption_key (generate one with `pgbackupgo keygen`) and store a copy somewhere safe"})
	}
	return append(checks, lockCheck(ctx, r))
}

// lockCheck sees whether the store refuses to overwrite on request. The
// repository lock is only exact when it does.
func lockCheck(ctx context.Context, r *repo.Repo) Check {
	bestEffort := Check{Name: "repository lock", Status: Warn,
		Detail: "this store has no conditional writes: the lock is best effort, so run only one pgbackupgo per database"}
	c, ok := r.Store.(storage.Creator)
	if !ok {
		return bestEffort
	}
	key := fmt.Sprintf("doctor/lock-%d", time.Now().UnixNano())
	defer func() { _ = r.Store.Delete(ctx, key) }()
	first, err := c.Create(ctx, key, []byte("1"))
	var second bool
	if err == nil {
		second, err = c.Create(ctx, key, []byte("2"))
	}
	switch {
	case errors.Is(err, storage.ErrUnsupported) || (err == nil && (!first || second)):
		return bestEffort
	case err != nil:
		return Check{Name: "repository lock", Status: Fail, Detail: err.Error(), Fix: "check permissions on the repository"}
	}
	return Check{Name: "repository lock", Status: OK, Detail: "conditional writes work"}
}

// SetupInstructions returns the exact steps to run once on the database
// server, filled in with the user's values.
func SetupInstructions(db config.Database, backupHost string) string {
	user, host := "pgbackup", "<database-host>"
	if cfg, err := pgconn.ParseConfig(db.URL); err == nil {
		if cfg.User != "" {
			user = cfg.User
		}
		host = cfg.Host
	}
	if backupHost == "" {
		backupHost = "<ip-of-this-machine>"
	}
	cidr := backupHost
	if !strings.Contains(cidr, "/") && !strings.HasPrefix(cidr, "<") {
		if strings.Contains(cidr, ":") {
			cidr += "/128"
		} else {
			cidr += "/32"
		}
	}

	return fmt.Sprintf(`Run these steps once on the database server (%[1]s).

1. Create a role for backups (in psql, as a superuser):

     CREATE ROLE %[2]s WITH LOGIN REPLICATION PASSWORD 'choose-a-strong-password';

2. Let it connect for replication from this machine. Add to pg_hba.conf:

     hostssl replication %[2]s %[3]s scram-sha-256

   (use "host" instead of "hostssl" only on a trusted private network)

3. Protect the server's disk, and enable incremental backups (Postgres 17+):

     ALTER SYSTEM SET max_slot_wal_keep_size = '50GB';
     ALTER SYSTEM SET summarize_wal = on;
     SELECT pg_reload_conf();

   No restart is needed for any of these steps.

4. Optional: allow named restore points ("pgbackupgo mark"):

     GRANT EXECUTE ON FUNCTION pg_create_restore_point(text) TO %[2]s;

5. Check everything from this machine:

     pgbackupgo doctor %[4]s
`, host, user, cidr, db.Name)
}
