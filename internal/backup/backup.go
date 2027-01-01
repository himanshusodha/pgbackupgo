// Package backup takes base backups: full, differential and incremental.
//
//	full         every page of the database
//	differential pages changed since the last FULL backup
//	incremental  pages changed since the last backup of ANY type
//
// Differential and incremental backups use Postgres 17's built-in
// incremental backup: we upload the parent backup's manifest, and the
// server sends only the blocks that changed since then (it knows, because
// summarize_wal = on tracks changed blocks). Restore later merges the chain
// with pg_combinebackup.
//
// A backup streams from the server straight into the repository, cut into
// chunks and uploaded in parallel. Nothing is staged on local disk, so the
// machine running pgbackupgo doesn't need terabytes of free space.
package backup

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

// Options controls one backup run.
type Options struct {
	Type           repo.BackupType
	FastCheckpoint bool
	MaxRateKB      int32
	Log            *slog.Logger
}

// Run takes one backup of db and stores it in r.
//
// If a differential or incremental backup has no parent to build on (no
// full backup yet, or the database was re-created), a full backup is taken
// instead and the returned manifest says so.
func Run(ctx context.Context, r *repo.Repo, db config.Database, opts Options) (*repo.Backup, error) {
	log := opts.Log
	if log == nil {
		log = slog.Default()
	}
	log = log.With("database", db.Name)

	conn, err := pg.ConnectReplication(ctx, db.URL)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.Background())

	info, err := pg.Identify(ctx, conn)
	if err != nil {
		return nil, err
	}
	if info.ServerVersion < pg.MinVersion {
		return nil, fmt.Errorf("Postgres %d is too old: pgbackupgo needs 15 or newer", info.ServerVersion/10000)
	}

	// Work out the type and, for diff/incr, the parent backup.
	typ := opts.Type
	var parent *repo.Backup
	if typ != repo.Full {
		if parent, err = findParent(ctx, r, db.Name, typ, info, conn); err != nil {
			return nil, err
		}
		if parent == nil {
			log.Info("no suitable parent backup yet, taking a full backup instead", "requested", typ)
			typ = repo.Full
		}
	}

	startTime, id, err := newID(ctx, r, db.Name, typ)
	if err != nil {
		return nil, err
	}
	log.Info("backup started", "id", id, "type", typ)

	opt := pg.BaseBackupOptions{
		Label:          "pgbackupgo " + id,
		FastCheckpoint: opts.FastCheckpoint,
		MaxRateKB:      opts.MaxRateKB,
	}
	if parent != nil {
		opt.Incremental = true
		if opt.ParentManifest, err = r.ReadArchive(ctx, parent, "backup_manifest"); err != nil {
			return nil, fmt.Errorf("read parent manifest: %w", err)
		}
	}

	// Each archive Postgres sends is written straight into a ChunkWriter.
	var archives []repo.Archive
	open := func(name string) (io.WriteCloser, error) {
		name, err := archiveName(name)
		if err != nil {
			return nil, err
		}
		return newArchiveWriter(ctx, r, db.Name, id, name, &archives), nil
	}

	// Only the base backup is throttled; WAL and metadata are not.
	ctx = storage.WithLimiter(ctx, r.UploadLimit)
	res, err := pg.BaseBackup(ctx, conn, opt, open)
	if err != nil {
		return nil, err
	}

	// Keep Postgres's own manifest too: the next incremental backup needs it.
	mw := newArchiveWriter(ctx, r, db.Name, id, "backup_manifest", &archives)
	if _, err := mw.Write(res.Manifest); err != nil {
		return nil, err
	}
	if err := mw.Close(); err != nil {
		return nil, err
	}

	b := &repo.Backup{
		ID:          id,
		Database:    db.Name,
		Type:        typ,
		StartLSN:    repo.FormatLSN(res.StartLSN),
		StopLSN:     repo.FormatLSN(res.StopLSN),
		Timeline:    res.Timeline,
		StartTime:   startTime,
		StopTime:    time.Now().UTC(),
		PGVersion:   info.ServerVersion,
		SystemID:    info.SystemID,
		SegmentSize: info.SegmentSize,
		Archives:    archives,
	}
	if parent != nil {
		b.Parent = parent.ID
	}
	for _, t := range res.Tablespaces {
		b.Tablespaces = append(b.Tablespaces, repo.Tablespace{OID: t.OID, Location: t.Location})
	}
	// The manifest is written last: only now does the backup "exist".
	if err := r.SaveBackup(ctx, b); err != nil {
		return nil, err
	}
	log.Info("backup finished", "id", id, "type", typ,
		"size", b.Size(), "stored", b.StoredSize(), "took", b.StopTime.Sub(b.StartTime).Round(time.Second))
	return b, nil
}

// newID picks a backup ID that isn't taken yet. IDs have one-second
// resolution, so if one was already used this second we wait for the next.
func newID(ctx context.Context, r *repo.Repo, db string, typ repo.BackupType) (time.Time, string, error) {
	for range 3 {
		now := time.Now().UTC()
		id := repo.NewBackupID(now, typ)
		exists, err := r.Store.Exists(ctx, repo.ChunkKey(db, id, "backup_manifest", 0))
		if err != nil {
			return now, "", err
		}
		if _, lerr := r.LoadBackup(ctx, db, id); !exists && lerr != nil {
			return now, id, nil
		}
		select {
		case <-time.After(time.Until(now.Truncate(time.Second).Add(time.Second))):
		case <-ctx.Done():
			return now, "", ctx.Err()
		}
	}
	return time.Time{}, "", fmt.Errorf("could not find a free backup id")
}

// findParent picks the backup a diff/incr builds on. It returns nil (take a
// full backup instead) when there is nothing suitable.
func findParent(ctx context.Context, r *repo.Repo, dbName string, typ repo.BackupType, info pg.Info, conn *pgconn.PgConn) (*repo.Backup, error) {
	if info.ServerVersion < pg.IncrementalVersion {
		return nil, fmt.Errorf("%s backups need Postgres 17 or newer (server is %d); use full backups", typ, info.ServerVersion/10000)
	}
	// Postgres can only tell which blocks changed if it tracks them.
	if v, err := pg.Show(ctx, conn, "summarize_wal"); err != nil {
		return nil, err
	} else if v != "on" {
		return nil, fmt.Errorf("%s backups need summarize_wal = on: run ALTER SYSTEM SET summarize_wal = on; SELECT pg_reload_conf();", typ)
	}
	backups, err := r.ListBackups(ctx, dbName)
	if err != nil {
		return nil, err
	}
	// Newest first; only backups of this same cluster can be a parent.
	for i := len(backups) - 1; i >= 0; i-- {
		b := backups[i]
		if b.SystemID != info.SystemID {
			continue
		}
		if typ == repo.Differential && b.Type != repo.Full {
			continue // a differential always builds on a full backup
		}
		if _, ok := b.Archive("backup_manifest"); !ok {
			continue
		}
		return &b, nil
	}
	return nil, nil
}

var archiveNameRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// archiveName turns a server-provided archive name ("./base.tar") into a
// safe storage key component ("base.tar").
func archiveName(raw string) (string, error) {
	name := path.Base(strings.TrimPrefix(raw, "./"))
	if !archiveNameRe.MatchString(name) || name == "backup_manifest" {
		return "", fmt.Errorf("unexpected archive name %q from server", raw)
	}
	return name, nil
}

// archiveWriter feeds one archive into a ChunkWriter and, on Close, records
// the archive and its chunks for the manifest.
type archiveWriter struct {
	*pipeline.ChunkWriter
	name     string
	archives *[]repo.Archive
}

func newArchiveWriter(ctx context.Context, r *repo.Repo, db, id, name string, archives *[]repo.Archive) *archiveWriter {
	cw := pipeline.NewChunkWriter(ctx, r.Store, r.Codec, r.ChunkSize, r.Workers, func(i int) string {
		return repo.ChunkKey(db, id, name, i)
	})
	return &archiveWriter{ChunkWriter: cw, name: name, archives: archives}
}

func (w *archiveWriter) Close() error {
	if err := w.ChunkWriter.Close(); err != nil {
		return err
	}
	*w.archives = append(*w.archives, repo.Archive{Name: w.name, Chunks: w.Chunks()})
	return nil
}
