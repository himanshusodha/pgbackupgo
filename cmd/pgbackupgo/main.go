// Command pgbackupgo backs up Postgres databases and restores them to any
// point in time. Run `pgbackupgo help` for the list of commands.
package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/backup"
	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/daemon"
	"github.com/himanshusodha/pgbackupgo/internal/doctor"
	"github.com/himanshusodha/pgbackupgo/internal/lock"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/pgserver"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/restore"
	"github.com/himanshusodha/pgbackupgo/internal/verify"
	"github.com/himanshusodha/pgbackupgo/internal/wal"
)

// version is set at build time: go build -ldflags "-X main.version=v1.0.0"
var version = "dev"

const usage = `pgbackupgo - back up Postgres and restore it to any second

Usage:
  pgbackupgo [--config FILE] <command> [arguments]

Setup:
  keygen                          print a new encryption key
  setup <db> [--backup-host IP]   print the steps to run once on the database server
  doctor [db]                     check the database and repository are ready

Backup:
  run                             stream WAL, run scheduled backups, serve the HTTP API
  backup <db> [--type full|diff|incr]
  wal-stream <db>                 only stream WAL, in the foreground
  slot drop <db> [--yes]          remove the replication slot, so the server stops keeping WAL

Recovery:
  restore-points <db>             what you can restore to: window, backups, named points
  mark <db> <name>                create a named restore point on the live database
  restore <db> --to DIR [--time TIME | --name NAME] [--dry-run]
          [--tablespace-mapping OLD=NEW]... [--start [--port N]]
  wal-fetch <db> <file> <dest>    used by Postgres (restore_command) during recovery

Maintenance:
  list <db>                       list backups
  verify <db> [--deep]            check backups and WAL are complete
  retention <db> [--keep-full N] [--keep-days N] [--dry-run]
  version

The config file defaults to ./pgbackupgo.toml, or $PGBACKUPGO_CONFIG.
Add --json to restore-points, list, verify and doctor for machine-readable output.
`

func main() {
	if err := run(os.Args[1:]); err != nil {
		var exit exitError
		if !errors.As(err, &exit) {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		if exit.err != nil {
			fmt.Fprintln(os.Stderr, "error:", exit.err)
		}
		os.Exit(exit.code)
	}
}

// exitError ends the program with a given status. err, if set, is printed.
type exitError struct {
	code int
	err  error
}

func (e exitError) Error() string { return fmt.Sprintf("exit %d: %v", e.code, e.err) }

// walFetchBroken is the exit status when WAL cannot be fetched for any reason
// other than "there is none". Postgres reads 1-125 as "end of WAL" and would
// open the database early, silently missing data; above 125 it stops recovery
// with an error, and recovery can be restarted once the cause is fixed.
const walFetchBroken = 126

// buildVersion is the version stamped at build time, or the module version
// for `go install`.
func buildVersion() string {
	if version == "dev" {
		if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
			return info.Main.Version
		}
	}
	return version
}

func run(args []string) error {
	global := flag.NewFlagSet("pgbackupgo", flag.ContinueOnError)
	global.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	defaultConfig := os.Getenv("PGBACKUPGO_CONFIG")
	if defaultConfig == "" {
		defaultConfig = "pgbackupgo.toml"
	}
	configPath := global.String("config", defaultConfig, "path to the config file")
	if err := global.Parse(args); err != nil {
		return err
	}
	if global.NArg() == 0 {
		fmt.Print(usage)
		return nil
	}
	cmd, rest := global.Arg(0), global.Args()[1:]

	// These two are run by Postgres itself, so they keep to its rules.
	switch cmd {
	case "wal-fetch":
		return cmdWALFetch(*configPath, rest)
	case "recovery-done":
		cmdRecoveryDone(rest)
		return nil
	}

	// Commands that don't need a config file.
	switch cmd {
	case "help", "-h", "--help":
		fmt.Print(usage)
		return nil
	case "version":
		fmt.Println("pgbackupgo", buildVersion())
		return nil
	case "keygen":
		return cmdKeygen()
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	// Ctrl-C / SIGTERM cancel the context so commands can stop cleanly.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch cmd {
	case "setup":
		return cmdSetup(cfg, rest)
	case "doctor":
		return cmdDoctor(ctx, cfg, rest)
	case "run":
		return cmdRun(ctx, cfg)
	case "backup":
		return cmdBackup(ctx, cfg, rest)
	case "wal-stream":
		return cmdWALStream(ctx, cfg, rest)
	case "restore-points":
		return cmdRestorePoints(ctx, cfg, rest)
	case "mark":
		return cmdMark(ctx, cfg, rest)
	case "restore":
		return cmdRestore(ctx, cfg, rest)
	case "slot":
		return cmdSlot(ctx, cfg, rest)
	case "list":
		return cmdList(ctx, cfg, rest)
	case "verify":
		return cmdVerify(ctx, cfg, rest)
	case "retention":
		return cmdRetention(ctx, cfg, rest)
	}
	return fmt.Errorf("unknown command %q (see `pgbackupgo help`)", cmd)
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

// parseArgs parses flags that may appear before or after positional
// arguments ("restore shop --to x" and "restore --to x shop" both work).
func parseArgs(fs *flag.FlagSet, args []string, positional int) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(pos) != positional {
		return nil, fmt.Errorf("%s: expected %d argument(s), got %d (see `pgbackupgo help`)", fs.Name(), positional, len(pos))
	}
	return pos, nil
}

// database looks up a database and opens the repository.
func database(cfg *config.Config, name string) (*config.Database, *repo.Repo, error) {
	db, err := cfg.Database(name)
	if err != nil {
		return nil, nil, err
	}
	r, err := repo.Open(cfg)
	return db, r, err
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// humanBytes prints sizes like "1.4 GB".
func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "KMGTPE"[exp])
}

func fmtTime(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05 UTC") }

// parseTime accepts RFC 3339 ("2027-01-04T14:32:00Z") or
// "2027-01-04 14:32:00" (read in the local time zone).
func parseTime(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot read time %q: use \"2027-01-04 14:32:00\" or RFC 3339", s)
}

// ---------------------------------------------------------------------------
// commands
// ---------------------------------------------------------------------------

func cmdKeygen() error {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	fmt.Println(base64.StdEncoding.EncodeToString(key))
	fmt.Fprintln(os.Stderr, "Put this in repo.encryption_key and keep a copy somewhere safe: without it backups cannot be restored.")
	return nil
}

func cmdSetup(cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	host := fs.String("backup-host", "", "IP address of the machine running pgbackupgo")
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	db, err := cfg.Database(pos[0])
	if err != nil {
		return err
	}
	fmt.Print(doctor.SetupInstructions(*db, *host))
	return nil
}

func cmdDoctor(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	names := fs.Args()
	if len(names) == 0 {
		for _, db := range cfg.Databases {
			names = append(names, db.Name)
		}
	}

	r, err := repo.Open(cfg)
	if err != nil {
		return err
	}
	report := map[string][]doctor.Check{"repository": doctor.CheckRepo(ctx, r)}
	report["repository"] = append(report["repository"], doctor.CheckConfig(ctx, cfg)...)
	for _, n := range names {
		db, err := cfg.Database(n)
		if err != nil {
			return err
		}
		report[n] = doctor.CheckDatabase(ctx, *db)
	}

	passed := true
	for _, checks := range report {
		passed = passed && doctor.Passed(checks)
	}
	if *asJSON {
		if err := printJSON(report); err != nil {
			return err
		}
	} else {
		for _, section := range append([]string{"repository"}, names...) {
			fmt.Printf("\n%s\n", section)
			for _, c := range report[section] {
				mark := map[string]string{doctor.OK: "✓", doctor.Warn: "!", doctor.Fail: "✗"}[c.Status]
				fmt.Printf("  %s %-24s %s\n", mark, c.Name, c.Detail)
				if c.Fix != "" && c.Status != doctor.OK {
					fmt.Printf("    fix: %s\n", c.Fix)
				}
			}
		}
		fmt.Println()
	}
	if !passed {
		return errors.New("some checks failed")
	}
	return nil
}

func cmdRun(ctx context.Context, cfg *config.Config) error {
	r, err := repo.Open(cfg)
	if err != nil {
		return err
	}
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	d := daemon.New(cfg, r, daemon.Options{Log: logger(), Binary: binary, Version: buildVersion()})
	return d.Run(ctx)
}

func cmdBackup(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	typeFlag := fs.String("type", "full", "full, diff or incr")
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	typ, err := repo.ParseBackupType(*typeFlag)
	if err != nil {
		return err
	}
	db, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}
	l, ctx, err := lock.Acquire(ctx, r.Store, lock.Prefix(db.Name), "manual backup", lock.Options{})
	if err != nil {
		return err
	}
	defer releaseLock(l)
	b, err := backup.Run(ctx, r, *db, backup.Options{
		Type: typ, FastCheckpoint: *cfg.Backup.FastCheckpoint, MaxRateKB: cfg.Backup.MaxRateKB, Log: logger(),
	})
	if err != nil {
		return err
	}
	fmt.Printf("backup %s (%s) done: %s, stored as %s\n", b.ID, b.Type, humanBytes(b.Size()), humanBytes(b.StoredSize()))
	return nil
}

func cmdWALStream(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("wal-stream", flag.ContinueOnError)
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	db, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}
	return wal.NewStreamer(r, *db, logger()).Run(ctx)
}

func cmdRestorePoints(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("restore-points", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "print JSON")
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	_, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}
	w, err := restore.Points(ctx, r, pos[0])
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(w)
	}
	if w.Earliest == nil {
		fmt.Printf("%s has no backups yet.\n", pos[0])
		return nil
	}
	fmt.Printf("recovery window for %s:\n  %s  →  %s\n", pos[0], fmtTime(*w.Earliest), fmtTime(*w.Latest))
	if w.WAL != nil {
		fmt.Printf("  WAL stored up to %s (lsn %s, updated %s ago)\n",
			fmtTime(w.WAL.FlushedTime), w.WAL.FlushedLSN, time.Since(w.WAL.UpdatedAt).Round(time.Second))
	} else {
		fmt.Println("  WAL streaming has not run: only the moments right after each backup can be restored")
	}
	if len(w.RestorePoints) > 0 {
		fmt.Println("\nnamed restore points:")
		for _, p := range w.RestorePoints {
			fmt.Printf("  %s  %s\n", fmtTime(p.Time), p.Name)
		}
	}
	fmt.Println("\nbackups (newest first):")
	for i := len(w.Backups) - 1; i >= 0; i-- {
		b := w.Backups[i]
		fmt.Printf("  %s  %-4s  %10s  %s\n", fmtTime(b.StopTime), b.Type, humanBytes(b.Size), b.BackupID)
	}
	return nil
}

func cmdMark(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("mark", flag.ContinueOnError)
	pos, err := parseArgs(fs, args, 2)
	if err != nil {
		return err
	}
	db, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}
	p, err := restore.Mark(ctx, r, *db, pos[1])
	if err != nil {
		return err
	}
	fmt.Printf("restore point %q created at %s (lsn %s)\n", p.Name, fmtTime(p.Time), p.LSN)
	return nil
}

// mappingFlag collects repeated --tablespace-mapping OLD=NEW arguments.
type mappingFlag map[string]string

func (m mappingFlag) String() string { return "" }

func (m mappingFlag) Set(v string) error {
	old, dest, err := restore.ParseMapping(v)
	if err != nil {
		return err
	}
	m[old] = dest
	return nil
}

func cmdRestore(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	to := fs.String("to", "", "new data directory to restore into (must not exist or be empty)")
	at := fs.String("time", "", "restore to this moment, e.g. \"2027-01-04 14:32:00\"")
	name := fs.String("name", "", "restore to a named restore point")
	dryRun := fs.Bool("dry-run", false, "only show the plan")
	start := fs.Bool("start", false, "start Postgres on the restored copy and wait until it is ready")
	port := fs.Int("port", 5440, "port for --start")
	mapping := mappingFlag{}
	fs.Var(mapping, "tablespace-mapping", "restore the tablespace at OLD into NEW (OLD=NEW, repeatable)")
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	if *at != "" && *name != "" {
		return errors.New("use either --time or --name, not both")
	}
	_, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}

	var target restore.Target
	if *at != "" {
		if target.Time, err = parseTime(*at); err != nil {
			return err
		}
	}
	target.Name = *name

	plan, err := restore.MakePlan(ctx, r, pos[0], target)
	if err != nil {
		return err
	}
	printPlan(plan)
	if *dryRun {
		return nil
	}
	if *to == "" {
		return errors.New("--to DIR is required (a new directory for the restored database)")
	}
	dir, err := filepath.Abs(*to)
	if err != nil {
		return err
	}

	// Find out that --start cannot work before downloading anything.
	tools := pgserver.Tools{BinDir: cfg.Postgres.BinDir}
	if *start {
		if err := tools.CheckVersion(ctx, plan.PGVersion/10000); err != nil {
			return err
		}
		l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(*port)))
		if err != nil {
			return fmt.Errorf("port %d is not free, pick another with --port: %w", *port, err)
		}
		l.Close()
	}
	if env := cfg.EnvSecrets(); len(env) > 0 && !*start {
		fmt.Fprintf(os.Stderr, "\nIMPORTANT: Postgres fetches WAL by running pgbackupgo, and needs these environment\n"+
			"variables when you start it: %s\n"+
			"Start it from a shell that has them, or keep the secrets in files instead\n"+
			"(repo.encryption_key_file, repo.s3.access_key_file, repo.s3.secret_key_file).\n\n", strings.Join(env, ", "))
	}

	binary, err := os.Executable()
	if err != nil {
		return err
	}
	opts := restore.Options{
		TargetDir:          dir,
		RestoreCommand:     restore.RestoreCommand(binary, cfg.Path(), pos[0]),
		RecoveryEndCommand: restore.RecoveryEndCommand(binary),
		TablespaceMapping:  mapping,
		Log:                logger(),
	}
	if cfg.Postgres.BinDir != "" {
		opts.CombineBinary = filepath.Join(cfg.Postgres.BinDir, "pg_combinebackup")
	}
	if err := restore.Execute(ctx, r, plan, opts); err != nil {
		return envHint(cfg, err)
	}

	logFile := filepath.Join(dir, "restore.log")
	if *start {
		fmt.Printf("starting Postgres on port %d and replaying WAL (log: %s)\n", *port, logFile)
		err := pgserver.Start(ctx, tools, pgserver.Options{DataDir: dir, Port: *port, LogFile: logFile})
		if err != nil {
			return fmt.Errorf("%w\nthe restored files are in %s; the server may still be running: "+
				"stop it with pg_ctl -D %s stop", err, dir, dir)
		}
		if err := restore.Cleanup(dir); err != nil {
			fmt.Fprintln(os.Stderr, "warning: restore settings not removed:", err)
		}
		fmt.Printf(`
The restored database is open. It accepts connections from this machine only,
with the same roles and passwords as the original:

  postgres://127.0.0.1:%d/postgres

Stop it with: pg_ctl -D %s stop
Your original database was not touched.
`, *port, dir)
		return nil
	}
	fmt.Printf(`
Restored files are ready in %[1]s.

Start Postgres %[2]d on it (pick a free port) and it replays WAL up to the target by itself:

  pg_ctl -D %[1]s -o "-p 5440" -l %[3]s start

Watch %[3]s; when it says "database system is ready to accept connections"
the restored database is open. Your original database was not touched.
`, dir, plan.PGVersion/10000, logFile)
	return nil
}

func printPlan(p *restore.Plan) {
	target := "the newest available moment"
	switch {
	case p.TargetName != "":
		target = fmt.Sprintf("restore point %q (%s)", p.TargetName, fmtTime(*p.TargetTime))
	case p.TargetTime != nil:
		target = fmtTime(*p.TargetTime)
	}
	fmt.Printf("restore plan for %s → %s\n", p.Database, target)
	for i, s := range p.Steps {
		fmt.Printf("  %d. %-4s %s  finished %s  (%s, download %s)\n",
			i+1, s.Type, s.BackupID, fmtTime(s.StopTime), humanBytes(s.Size), humanBytes(s.Stored))
	}
	for _, t := range p.Tablespaces {
		fmt.Printf("     tablespace %d, was at %s\n", t.OID, t.Location)
	}
	fmt.Printf("  %d. replay WAL up to the target (WAL stored until %s)\n", len(p.Steps)+1, fmtTime(p.WALUntil))
	fmt.Printf("download %s, needs about %s of disk", humanBytes(p.DownloadBytes), humanBytes(p.RestoredBytes))
	if p.NeedsCombine {
		fmt.Printf(" plus room for each backup while pg_combinebackup merges them")
	}
	fmt.Println()
}

// cmdWALFetch is Postgres's restore_command. It deliberately handles no
// signals: Postgres must see it die from the one that stops the server.
func cmdWALFetch(configPath string, args []string) error {
	broken := func(err error) error { return exitError{walFetchBroken, err} }
	if len(args) != 3 {
		return broken(errors.New("usage: wal-fetch <db> <file> <dest>"))
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		return broken(err)
	}
	r, err := repo.Open(cfg)
	if err != nil {
		return broken(envHint(cfg, err))
	}
	err = wal.Fetch(context.Background(), r, args[0], args[1], args[2])
	switch {
	case errors.Is(err, wal.ErrNotFound):
		return exitError{code: 1} // normal at the end of recovery: tell Postgres quietly
	case err != nil:
		return broken(envHint(cfg, err))
	}
	return nil
}

// envHint adds the likely cause to a repository error: the config uses
// environment variables that this process does not have.
func envHint(cfg *config.Config, err error) error {
	if unset := cfg.UnsetEnv(); len(unset) > 0 {
		return fmt.Errorf("%w (the [repo] settings use %s, not set here: Postgres needs it too when it runs "+
			"wal-fetch; set it, or use the *_file settings)", err, strings.Join(unset, ", "))
	}
	return err
}

// cmdRecoveryDone is Postgres's recovery_end_command. A failure here must not
// stop the database from opening, so it only warns.
func cmdRecoveryDone(args []string) {
	if len(args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: recovery-done <data directory>")
		return
	}
	if err := restore.Cleanup(args[0]); err != nil {
		fmt.Fprintln(os.Stderr, "warning: restore settings not removed:", err)
	}
}

func cmdSlot(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("slot", flag.ContinueOnError)
	yes := fs.Bool("yes", false, "do not ask for confirmation")
	pos, err := parseArgs(fs, args, 2)
	if err != nil {
		return err
	}
	if pos[0] != "drop" {
		return fmt.Errorf("unknown slot command %q: use `slot drop <db>`", pos[0])
	}
	db, err := cfg.Database(pos[1])
	if err != nil {
		return err
	}
	conn, err := pg.ConnectReplication(ctx, db.URL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	slot, err := pg.ReadSlot(ctx, conn, db.Slot)
	if err != nil {
		return err
	}
	if !slot.Exists {
		fmt.Printf("there is no replication slot %s\n", db.Slot)
		return nil
	}
	if !*yes {
		fmt.Printf("Dropping slot %s lets the server delete WAL that may not be backed up yet.\n"+
			"Restores cannot cross that gap: take a new full backup afterwards.\n", db.Slot)
		if !confirm(os.Stdin, os.Stdout, db.Slot) {
			return errors.New("not dropped")
		}
	}
	// The server itself refuses to drop a slot that is in use.
	if err := pg.DropSlot(ctx, conn, db.Slot); err != nil {
		return err
	}
	fmt.Printf("dropped replication slot %s\n", db.Slot)
	return nil
}

// confirm asks the user to type word.
func confirm(in io.Reader, out io.Writer, word string) bool {
	fmt.Fprintf(out, "Type %s to confirm: ", word)
	var answer string
	_, _ = fmt.Fscanln(in, &answer)
	return answer == word
}

func releaseLock(l *lock.Lock) {
	if err := l.Release(); err != nil {
		fmt.Fprintln(os.Stderr, "warning:", err)
	}
}

func cmdList(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "print JSON")
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	_, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}
	backups, err := r.ListBackups(ctx, pos[0])
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(backups)
	}
	if len(backups) == 0 {
		fmt.Printf("%s has no backups yet.\n", pos[0])
		return nil
	}
	fmt.Printf("%-18s %-4s %-18s %-22s %10s %10s\n", "ID", "TYPE", "PARENT", "FINISHED", "SIZE", "STORED")
	for _, b := range backups {
		parent := b.Parent
		if parent == "" {
			parent = "-"
		}
		fmt.Printf("%-18s %-4s %-18s %-22s %10s %10s\n", b.ID, b.Type, parent, fmtTime(b.StopTime), humanBytes(b.Size()), humanBytes(b.StoredSize()))
	}
	return nil
}

func cmdVerify(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	deep := fs.Bool("deep", false, "download every chunk and check its hash")
	asJSON := fs.Bool("json", false, "print JSON")
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	_, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}
	rep, err := verify.Run(ctx, r, pos[0], *deep)
	if err != nil {
		return err
	}
	if *asJSON {
		if err := printJSON(rep); err != nil {
			return err
		}
	} else {
		for _, b := range rep.Backups {
			status := "ok"
			if !b.OK {
				status = "PROBLEM: " + strings.Join(b.Problems, "; ")
			}
			fmt.Printf("  backup %s (%d chunks): %s\n", b.ID, b.Chunks, status)
		}
		fmt.Printf("  WAL: %d segments stored", rep.WALSegments)
		if rep.MissingCount > 0 {
			fmt.Printf(", %d MISSING (first: %s)", rep.MissingCount, strings.Join(rep.MissingWAL, ", "))
		}
		fmt.Println()
	}
	if !rep.OK {
		return errors.New("verification found problems")
	}
	if !*asJSON {
		fmt.Println("everything checks out")
	}
	return nil
}

func cmdRetention(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("retention", flag.ContinueOnError)
	keep := fs.Int("keep-full", -1, "full backups to keep (default: keep_full from the config)")
	keepDays := fs.Int("keep-days", -1, "days to stay restorable (default: keep_days from the config)")
	dryRun := fs.Bool("dry-run", false, "only show what would be deleted")
	pos, err := parseArgs(fs, args, 1)
	if err != nil {
		return err
	}
	db, r, err := database(cfg, pos[0])
	if err != nil {
		return err
	}
	if *keep < 0 {
		*keep = db.KeepFull
	}
	if *keepDays < 0 {
		*keepDays = db.KeepDays
	}
	policy := repo.Policy{KeepFull: *keep, KeepDays: *keepDays}
	if policy.Unlimited() {
		fmt.Println("keep_full and keep_days are 0: every backup is kept. Pass --keep-full N or --keep-days N, or set one in the config.")
		return nil
	}

	var plan repo.RetentionPlan
	if *dryRun {
		backups, err := r.ListBackups(ctx, db.Name)
		if err != nil {
			return err
		}
		walNames, err := r.ListWAL(ctx, db.Name)
		if err != nil {
			return err
		}
		plan = repo.PlanRetention(backups, walNames, policy, time.Now())
	} else {
		l, ctx, err := lock.Acquire(ctx, r.Store, lock.Prefix(db.Name), "manual retention", lock.Options{})
		if err != nil {
			return err
		}
		defer releaseLock(l)
		if plan, err = r.ApplyRetention(ctx, db.Name, policy, time.Now()); err != nil {
			return err
		}
	}

	verb := "deleted"
	if *dryRun {
		verb = "would delete"
	}
	for _, b := range plan.Delete {
		fmt.Printf("%s backup %s (%s)\n", verb, b.ID, b.Type)
	}
	fmt.Printf("%s %d backups, %d WAL files, %d interrupted backups; kept %d backups\n",
		verb, len(plan.Delete), len(plan.DeleteWAL), len(plan.Incomplete), len(plan.Keep))
	return nil
}
