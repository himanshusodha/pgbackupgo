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
	if err := prepareEmptyDir(opts.TargetDir); err != nil {
		return err
	}

	started := time.Now()
	if !plan.NeedsCombine {
		// One full backup: unpack straight into the target.
		log.Info("restoring backup", "id", plan.chain[0].ID, "to", opts.TargetDir)
		if err := extractBackup(ctx, r, &plan.chain[0], opts.TargetDir); err != nil {
			return err
		}
	} else {
		if err := restoreChain(ctx, r, plan, opts, log); err != nil {
			return err
		}
	}

	if err := writeRecoveryConfig(opts.TargetDir, opts.RestoreCommand, plan); err != nil {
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
func restoreChain(ctx context.Context, r *repo.Repo, plan *Plan, opts Options, log *slog.Logger) error {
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
	for i := range plan.chain {
		b := &plan.chain[i]
		dir := filepath.Join(parts, fmt.Sprintf("%02d-%s", i, b.ID))
		log.Info("restoring backup", "id", b.ID, "type", b.Type, "step", i+1, "of", len(plan.chain))
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		if err := extractBackup(ctx, r, b, dir); err != nil {
			return err
		}
		dirs = append(dirs, dir)
	}

	// pg_combinebackup creates the output directory itself.
	if err := os.Remove(opts.TargetDir); err != nil {
		return err
	}
	log.Info("merging backups with pg_combinebackup", "backups", len(dirs))
	args := append(dirs, "-o", opts.TargetDir)
	out, err := exec.CommandContext(ctx, combine, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("pg_combinebackup failed: %v\n%s", err, out)
	}
	return nil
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

// extractBackup downloads one backup into dir: base.tar is unpacked, and
// Postgres's backup_manifest is written next to it (pg_combinebackup and
// pg_verifybackup need it).
func extractBackup(ctx context.Context, r *repo.Repo, b *repo.Backup, dir string) error {
	for _, a := range b.Archives {
		switch a.Name {
		case "base.tar":
			if err := downloadAndExtract(ctx, r, a.Chunks, dir); err != nil {
				return fmt.Errorf("backup %s: %w", b.ID, err)
			}
		case "backup_manifest":
			f, err := os.OpenFile(filepath.Join(dir, "backup_manifest"), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				return err
			}
			err = pipeline.Download(ctx, r.Store, r.Codec, a.Chunks, r.Workers, f)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return fmt.Errorf("backup %s manifest: %w", b.ID, err)
			}
		default:
			return fmt.Errorf("backup %s contains tablespace archive %s; restoring extra tablespaces is not supported yet", b.ID, a.Name)
		}
	}
	return nil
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

// extractTar unpacks a Postgres base backup tar into dir. It refuses
// entries that would land outside dir.
func extractTar(src io.Reader, dir string) error {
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
		target := filepath.Join(dir, name)

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o700); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, hdr.FileInfo().Mode().Perm()|0o600)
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
			// Base backups only contain links for extra tablespaces.
			return fmt.Errorf("backup contains a link (%s); restoring tablespaces is not supported yet", hdr.Name)
		default:
			// Nothing else appears in base backups; skip quietly.
		}
	}
}

// writeRecoveryConfig tells Postgres, on its next start, to recover: fetch
// WAL with restore_command, stop at the target, then open for writes.
func writeRecoveryConfig(dir, restoreCommand string, plan *Plan) error {
	var b strings.Builder
	fmt.Fprintf(&b, "\n# Added by pgbackupgo restore on %s\n", time.Now().UTC().Format(time.RFC3339))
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

	f, err := os.OpenFile(filepath.Join(dir, "postgresql.auto.conf"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(b.String()); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// The presence of recovery.signal is what puts Postgres into recovery.
	return os.WriteFile(filepath.Join(dir, "recovery.signal"), nil, 0o600)
}

// quote makes a Postgres configuration string literal.
func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
