package restore

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// Options controls where and how a plan is executed.
type Options struct {
	// TargetDir is the new data directory. It must not exist, or be empty.
	TargetDir string

	// RestoreCommand is written as Postgres's restore_command, normally
	// built with RestoreCommand(). Postgres runs it to fetch each WAL file.
	RestoreCommand string

	// TablespaceMapping moves tablespaces: old location on the server → new
	// empty directory. Unmapped ones go to "<TargetDir>-tablespaces/<oid>";
	// a restore never writes to the old location unless you map it there.
	TablespaceMapping map[string]string

	// RecoveryEndCommand is written as recovery_end_command, normally
	// built with RecoveryEndCommand(). It removes the restore settings once
	// the restored database is open. Empty leaves them in place.
	RecoveryEndCommand string

	// CombineBinary merges a diff/incr chain (default "pg_combinebackup",
	// which ships with Postgres 17+ and must match the backup's version).
	CombineBinary string

	Log *slog.Logger
}

// RestoreCommand builds the restore_command that calls this binary back.
func RestoreCommand(binary, configPath, db string) string {
	return fmt.Sprintf(`"%s" --config "%s" wal-fetch %s "%%f" "%%p"`, binary, configPath, db)
}

// Execute restores the plan into opts.TargetDir. When it returns, the
// directory is ready: start Postgres on it and recovery runs by itself.
func Execute(ctx context.Context, r *repo.Repo, plan *Plan, opts Options) error {
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	if opts.RestoreCommand == "" {
		return errors.New("restore command is required")
	}
	var err error
	if opts.TargetDir != "" {
		// Tablespace links, and pg_combinebackup, need absolute paths.
		if opts.TargetDir, err = filepath.Abs(opts.TargetDir); err != nil {
			return err
		}
	}
	spaces, err := newTablespaces(plan, opts)
	if err != nil {
		return err
	}
	if err := prepareEmptyDir(opts.TargetDir); err != nil {
		return err
	}

	started := time.Now()
	if !plan.NeedsCombine {
		// One full backup: unpack straight into the target.
		log.Info("restoring backup", "id", plan.chain[0].ID, "to", opts.TargetDir)
		dirs, err := extractBackup(ctx, r, &plan.chain[0], opts.TargetDir, spaces.prepare)
		if err != nil {
			return err
		}
		if err := linkTablespaces(opts.TargetDir, dirs); err != nil {
			return err
		}
		if err := spaces.used(); err != nil {
			return err
		}
	} else {
		if err := restoreChain(ctx, r, plan, opts, spaces, log); err != nil {
			return err
		}
	}

	if err := writeRecoveryConfig(opts.TargetDir, opts.RestoreCommand, opts.RecoveryEndCommand, plan); err != nil {
		return err
	}
	// Postgres refuses to start unless only its owner can read the directory.
	if err := os.Chmod(opts.TargetDir, 0o700); err != nil {
		return err
	}
	log.Info("restore files ready", "dir", opts.TargetDir, "took", time.Since(started).Round(time.Second))
	return nil
}

// restoreChain unpacks every backup of a diff/incr chain into its own
// folder, then lets pg_combinebackup merge them into the target.
func restoreChain(ctx context.Context, r *repo.Repo, plan *Plan, opts Options, spaces *tablespaces, log *slog.Logger) error {
	combine := opts.CombineBinary
	if combine == "" {
		combine = "pg_combinebackup"
	}
	if _, err := exec.LookPath(combine); err != nil {
		return fmt.Errorf("%s not found: install the Postgres %d client tools to restore differential/incremental backups",
			combine, plan.PGVersion/10000)
	}

	parts := opts.TargetDir + ".parts"
	if err := os.MkdirAll(parts, 0o700); err != nil {
		return err
	}
	defer os.RemoveAll(parts)

	var dirs []string
	var last []extractedSpace // tablespaces of the newest backup
	for i := range plan.chain {
		b := &plan.chain[i]
		dir := filepath.Join(parts, fmt.Sprintf("%02d-%s", i, b.ID))
		log.Info("restoring backup", "id", b.ID, "type", b.Type, "step", i+1, "of", len(plan.chain))
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		staging := dir + ".tablespaces"
		extracted, err := extractBackup(ctx, r, b, dir, func(oid, _ string) (string, error) {
			return filepath.Join(staging, oid), nil
		})
		if err != nil {
			return err
		}
		if err := linkTablespaces(dir, extracted); err != nil {
			return err
		}
		dirs = append(dirs, dir)
		last = extracted
	}

	// pg_combinebackup is told where each tablespace of the newest backup
	// should end up.
	args := append([]string{}, dirs...)
	var final []extractedSpace
	for _, e := range last {
		if e.location == "" {
			continue // lives inside the data directory
		}
		dest, err := spaces.destination(e.oid, e.location)
		if err != nil {
			return err
		}
		if _, err := spaces.prepare(e.oid, e.location); err != nil {
			return err
		}
		args = append(args, "-T", escapeMapping(e.dir)+"="+escapeMapping(dest))
		final = append(final, extractedSpace{oid: e.oid, location: e.location, dir: dest})
	}
	if err := spaces.used(); err != nil {
		return err
	}

	// pg_combinebackup creates the output directory itself.
	if err := os.Remove(opts.TargetDir); err != nil {
		return err
	}
	log.Info("merging backups with pg_combinebackup", "backups", len(dirs))
	args = append(args, "-o", opts.TargetDir)
	out, err := exec.CommandContext(ctx, combine, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("pg_combinebackup failed: %v\n%s", err, out)
	}
	// The copied tablespace_map still names the old locations, and Postgres
	// would follow it on startup.
	return rewriteTablespaceMap(opts.TargetDir, final)
}

// prepareEmptyDir creates dir, or accepts it if it exists and is empty.
func prepareEmptyDir(dir string) error {
	if dir == "" {
		return errors.New("target directory is required")
	}
	entries, err := os.ReadDir(dir)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return os.MkdirAll(dir, 0o700)
	case err != nil:
		return err
	case len(entries) > 0:
		return fmt.Errorf("target directory %s is not empty; restores never overwrite existing data", dir)
	}
	return nil
}

// extractedSpace is one tablespace unpacked from a backup.
type extractedSpace struct {
	oid      string
	location string // where it was on the server; "" if inside the data directory
	dir      string // where its files are now
}

// extractBackup downloads one backup into dir: base.tar is unpacked,
// Postgres's backup_manifest is written next to it (pg_combinebackup and
// pg_verifybackup need it), and every tablespace archive goes to the
// directory place() names for it.
func extractBackup(ctx context.Context, r *repo.Repo, b *repo.Backup, dir string,
	place func(oid, location string) (string, error)) ([]extractedSpace, error) {
	// base.tar comes first: it says where the tablespaces were.
	base, ok := b.Archive("base.tar")
	if !ok {
		return nil, fmt.Errorf("backup %s has no base.tar", b.ID)
	}
	if err := downloadAndExtract(ctx, r, base.Chunks, dir); err != nil {
		return nil, fmt.Errorf("backup %s: %w", b.ID, err)
	}
	locations, err := readTablespaceMap(dir)
	if err != nil {
		return nil, fmt.Errorf("backup %s: %w", b.ID, err)
	}

	var spaces []extractedSpace
	for _, a := range b.Archives {
		switch {
		case a.Name == "base.tar":
		case a.Name == "backup_manifest":
			f, err := os.OpenFile(filepath.Join(dir, "backup_manifest"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				return nil, err
			}
			err = pipeline.Download(ctx, r.Store, r.Codec, a.Chunks, r.Workers, f)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return nil, fmt.Errorf("backup %s manifest: %w", b.ID, err)
			}
		case tablespaceArchiveRe.MatchString(a.Name):
			space := extractedSpace{oid: strings.TrimSuffix(a.Name, ".tar")}
			if space.location = locations[space.oid]; space.location != "" {
				if space.dir, err = place(space.oid, space.location); err != nil {
					return nil, err
				}
			} else if inPlace(b, space.oid) {
				space.dir = filepath.Join(dir, "pg_tblspc", space.oid)
			} else {
				return nil, fmt.Errorf("backup %s: tablespace %s is not listed in tablespace_map", b.ID, space.oid)
			}
			if err := os.MkdirAll(space.dir, 0o700); err != nil {
				return nil, err
			}
			if err := downloadAndExtract(ctx, r, a.Chunks, space.dir); err != nil {
				return nil, fmt.Errorf("backup %s tablespace %s: %w", b.ID, space.oid, err)
			}
			spaces = append(spaces, space)
		default:
			return nil, fmt.Errorf("backup %s contains an unknown archive %q", b.ID, a.Name)
		}
	}
	return spaces, nil
}

// downloadAndExtract streams chunks through a pipe into a tar reader, so a
// terabyte base.tar never has to fit in memory or be staged on disk.
func downloadAndExtract(ctx context.Context, r *repo.Repo, chunks []pipeline.Chunk, dir string) error {
	pr, pw := io.Pipe()
	go func() {
		pw.CloseWithError(pipeline.Download(ctx, r.Store, r.Codec, chunks, r.Workers, pw))
	}()
	err := extractTar(pr, dir)
	pr.CloseWithError(err) // stops the downloader if extraction failed
	return err
}

// extractTar unpacks a Postgres backup tar into dir. It refuses entries that
// would land outside dir, and creates no links from the archive.
func extractTar(src io.Reader, dir string) error {
	// os.Root refuses any path that would leave dir, symlinks included.
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()

	tr := tar.NewReader(src)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read backup archive: %w", err)
		}
		name := filepath.Clean(filepath.FromSlash(hdr.Name))
		if filepath.IsAbs(name) || name == ".." || strings.HasPrefix(name, ".."+string(filepath.Separator)) {
			return fmt.Errorf("refusing unsafe path in backup: %q", hdr.Name)
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(name, 0o700); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := root.MkdirAll(filepath.Dir(name), 0o700); err != nil {
				return err
			}
			f, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, hdr.FileInfo().Mode().Perm()&0o700|0o600)
			if err != nil {
				return err
			}
			_, err = io.Copy(f, tr)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
		case tar.TypeSymlink, tar.TypeLink:
			// The only links in a base backup point at tablespaces. We make
			// those ourselves, to where the tablespace was restored.
			if hdr.Typeflag == tar.TypeSymlink && tablespaceLinkRe.MatchString(filepath.ToSlash(name)) {
				continue
			}
			return fmt.Errorf("refusing unexpected link in backup: %q", hdr.Name)
		default:
			// Nothing else appears in base backups; skip quietly.
		}
	}
}

// The lines that mark what restore added to postgresql.auto.conf.
const (
	settingsBegin = "# Added by pgbackupgo restore on "
	settingsEnd   = "# End of pgbackupgo restore settings"
)

// RecoveryEndCommand builds the recovery_end_command that tidies up. Postgres
// runs it from the data directory, so "." is the restored copy.
func RecoveryEndCommand(binary string) string {
	return fmt.Sprintf(`"%s" recovery-done .`, binary)
}

// writeRecoveryConfig tells Postgres, on its next start, to recover: fetch
// WAL with restore_command, stop at the target, then open for writes.
func writeRecoveryConfig(dir, restoreCommand, endCommand string, plan *Plan) error {
	var b strings.Builder
	fmt.Fprintf(&b, "\n%s%s\n", settingsBegin, time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "restore_command = %s\n", quote(restoreCommand))
	switch {
	case plan.TargetName != "":
		fmt.Fprintf(&b, "recovery_target_name = %s\n", quote(plan.TargetName))
	case plan.TargetTime != nil:
		fmt.Fprintf(&b, "recovery_target_time = %s\n", quote(plan.TargetTime.UTC().Format("2006-01-02 15:04:05.999999-07")))
	}
	if plan.TargetName != "" || plan.TargetTime != nil {
		// Once the target is reached, become a normal read-write database.
		b.WriteString("recovery_target_action = 'promote'\n")
	}
	if endCommand != "" {
		fmt.Fprintf(&b, "recovery_end_command = %s\n", quote(endCommand))
	}
	b.WriteString(settingsEnd + "\n")

	// A backup of an earlier restore (or of a standby) can carry settings
	// that would clash with ours.
	conf := filepath.Join(dir, "postgresql.auto.conf")
	old, err := os.ReadFile(conf)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := replaceFile(conf, stripRestoreSettings(string(old))+b.String()); err != nil {
		return err
	}
	// standby.signal (present when the backup came from a standby) would keep
	// the copy read-only forever.
	if err := os.Remove(filepath.Join(dir, "standby.signal")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// The presence of recovery.signal is what puts Postgres into recovery.
	return os.WriteFile(filepath.Join(dir, "recovery.signal"), nil, 0o600)
}

// stripRestoreSettings removes every block restore added.
func stripRestoreSettings(conf string) string {
	var out []string
	inside := false
	for _, line := range strings.SplitAfter(conf, "\n") {
		text := strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(text, settingsBegin):
			inside = true
			// Drop the blank line written before the block.
			if n := len(out); n > 0 && strings.TrimSpace(out[n-1]) == "" {
				out = out[:n-1]
			}
			continue
		case inside && text == settingsEnd:
			inside = false
			continue
		case inside:
			// Blocks from older versions have no end line: they stop at the
			// first line that is not one of ours.
			if restoreSettingRe.MatchString(text) {
				continue
			}
			inside = false
		}
		out = append(out, line)
	}
	return strings.Join(out, "")
}

var restoreSettingRe = regexp.MustCompile(`^(restore_command|recovery_target_name|recovery_target_time|recovery_target_action|recovery_end_command) = `)

// Cleanup removes the restore settings from a data directory whose recovery
// is over. While recovery.signal is there, nothing is changed.
func Cleanup(dir string) error {
	if _, err := os.Stat(filepath.Join(dir, "recovery.signal")); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return errors.New("the database is still in recovery; settings left in place")
		}
		return err
	}
	conf := filepath.Join(dir, "postgresql.auto.conf")
	old, err := os.ReadFile(conf)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	cleaned := stripRestoreSettings(string(old))
	if cleaned == string(old) {
		return nil
	}
	return replaceFile(conf, cleaned)
}

// replaceFile swaps in new content atomically, readable by the owner only.
func replaceFile(path, content string) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".pgbackupgo-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(content)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// quote makes a Postgres configuration string literal.
func quote(s string) string {
	return "'" + strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), "'", "''") + "'"
}
