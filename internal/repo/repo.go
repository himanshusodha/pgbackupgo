// Package repo defines how backups are laid out in storage and reads and
// writes the metadata that describes them.
//
// Layout (one folder per database):
//
//	<db>/backups/<id>/backup.json          manifest: what the backup contains
//	<db>/backups/<id>/<archive>/000000     chunks of each archive (base.tar, ...)
//	<db>/wal/000000010000000A000000F3      one WAL segment (compressed, encrypted)
//	<db>/wal/000000010000000A000000F4.partial  the segment still being written
//	<db>/wal/00000002.history              timeline history after a failover
//	<db>/status.json                       how far WAL streaming has got
//	<db>/lock/000000000007.json            who may back up or delete right now
//	<db>/test-restore.json                 outcome of the last scheduled test restore
//	<db>/restore-points.json               named points created with `mark`
//
// The repository is the source of truth: with only the bucket and the
// encryption key, any machine can list and restore every backup.
package repo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

// Repo bundles the store with the codec and tuning used to read/write it.
type Repo struct {
	Store     storage.Store
	Codec     *pipeline.Codec
	ChunkSize int // bytes per stored chunk
	Workers   int // parallel uploads/downloads

	UploadLimit *storage.Limiter // caps backup uploads; nil = no limit
}

// Open builds a Repo from the config file.
func Open(cfg *config.Config) (*Repo, error) {
	var (
		store storage.Store
		err   error
	)
	switch cfg.Repo.Type {
	case "local":
		store, err = storage.NewLocal(cfg.Repo.Path)
	case "s3":
		s := cfg.Repo.S3
		store, err = storage.NewS3(storage.S3Config{
			Endpoint: s.Endpoint, Bucket: s.Bucket, Prefix: s.Prefix, Region: s.Region,
			AccessKey: s.AccessKey, SecretKey: s.SecretKey, Insecure: s.Insecure,
		})
	default:
		err = fmt.Errorf("unknown repo type %q", cfg.Repo.Type)
	}
	if err != nil {
		return nil, err
	}
	key, err := cfg.EncryptionKey()
	if err != nil {
		return nil, err
	}
	codec, err := pipeline.NewCodec(key)
	if err != nil {
		return nil, err
	}
	return &Repo{Store: store, Codec: codec, ChunkSize: cfg.Backup.ChunkSizeMB << 20, Workers: cfg.Backup.Workers,
		UploadLimit: storage.NewLimiter(cfg.Backup.MaxUploadKB)}, nil
}

// ---------------------------------------------------------------------------
// Backups
// ---------------------------------------------------------------------------

// BackupType is full, differential or incremental.
type BackupType string

const (
	// Full copies every page.
	Full BackupType = "full"
	// Differential copies pages changed since the last full backup.
	Differential BackupType = "diff"
	// Incremental copies pages changed since the last backup of any type.
	Incremental BackupType = "incr"
)

// ParseBackupType accepts "full", "diff"/"differential", "incr"/"incremental".
func ParseBackupType(s string) (BackupType, error) {
	switch strings.ToLower(s) {
	case "full":
		return Full, nil
	case "diff", "differential":
		return Differential, nil
	case "incr", "incremental":
		return Incremental, nil
	}
	return "", fmt.Errorf("unknown backup type %q (use full, diff or incr)", s)
}

// Backup is the manifest of one backup, stored as backup.json.
type Backup struct {
	ID       string     `json:"id"`
	Database string     `json:"database"`
	Type     BackupType `json:"type"`
	Parent   string     `json:"parent,omitempty"` // previous backup in the chain (not for full)

	// StartLSN..StopLSN is the WAL range needed to make the copied files
	// consistent. A restore can target any time after StopTime.
	StartLSN  string    `json:"start_lsn"`
	StopLSN   string    `json:"stop_lsn"`
	Timeline  int32     `json:"timeline"`
	StartTime time.Time `json:"start_time"`
	StopTime  time.Time `json:"stop_time"`

	PGVersion   int    `json:"pg_version"`       // server_version_num, e.g. 170004
	SystemID    string `json:"system_id"`        // identifies the Postgres cluster
	SegmentSize uint64 `json:"wal_segment_size"` // bytes per WAL segment

	Archives []Archive `json:"archives"`

	// Tablespaces lists the extra tablespaces. Backups made before this
	// field existed have their archives but not this list.
	Tablespaces []Tablespace `json:"tablespaces,omitempty"`
}

// Tablespace is an extra tablespace and where it was on the server.
type Tablespace struct {
	OID      int32  `json:"oid"`
	Location string `json:"location"`
}

// Archive is one stream of the backup: "base.tar" (the data directory),
// "<oid>.tar" for extra tablespaces, and "backup_manifest" (Postgres's own
// list of files, needed for incremental backups).
type Archive struct {
	Name   string           `json:"name"`
	Chunks []pipeline.Chunk `json:"chunks"`
}

// Size is the plain (uncompressed) size of the backup in bytes.
func (b Backup) Size() int64 {
	var n int64
	for _, a := range b.Archives {
		for _, c := range a.Chunks {
			n += c.Size
		}
	}
	return n
}

// StoredSize is the size in the repository (compressed and encrypted).
func (b Backup) StoredSize() int64 {
	var n int64
	for _, a := range b.Archives {
		for _, c := range a.Chunks {
			n += c.StoredSize
		}
	}
	return n
}

// Archive returns the archive with the given name.
func (b Backup) Archive(name string) (Archive, bool) {
	for _, a := range b.Archives {
		if a.Name == name {
			return a, true
		}
	}
	return Archive{}, false
}

// NewBackupID names a backup by its start time (UTC) plus a letter for its
// type, e.g. "20270104T020000F". IDs sort in time order.
func NewBackupID(t time.Time, typ BackupType) string {
	letter := map[BackupType]string{Full: "F", Differential: "D", Incremental: "I"}[typ]
	return t.UTC().Format("20060102T150405") + letter
}

// backupIDTime reads the time back out of an ID.
func backupIDTime(id string) (time.Time, bool) {
	if len(id) < 15 {
		return time.Time{}, false
	}
	t, err := time.Parse("20060102T150405", id[:15])
	return t, err == nil
}

func backupPrefix(db, id string) string { return db + "/backups/" + id + "/" }

func manifestKey(db, id string) string { return backupPrefix(db, id) + "backup.json" }

// ChunkKey is where chunk i of an archive is stored.
func ChunkKey(db, id, archive string, i int) string {
	return fmt.Sprintf("%s%s/%06d", backupPrefix(db, id), archive, i)
}

// SaveBackup writes the manifest. It is always the last thing written for a
// backup: a backup folder without backup.json is incomplete and ignored.
func (r *Repo) SaveBackup(ctx context.Context, b *Backup) error {
	data, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return err
	}
	return r.Store.Put(ctx, manifestKey(b.Database, b.ID), data)
}

// LoadBackup reads one manifest.
func (r *Repo) LoadBackup(ctx context.Context, db, id string) (*Backup, error) {
	data, err := r.Store.Get(ctx, manifestKey(db, id))
	if errors.Is(err, storage.ErrNotFound) {
		return nil, fmt.Errorf("backup %s not found for database %s", id, db)
	}
	if err != nil {
		return nil, err
	}
	var b Backup
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("backup %s: bad manifest: %w", id, err)
	}
	return &b, nil
}

// ListBackups returns all complete backups of db, oldest first.
func (r *Repo) ListBackups(ctx context.Context, db string) ([]Backup, error) {
	keys, err := r.Store.List(ctx, db+"/backups/")
	if err != nil {
		return nil, err
	}
	var out []Backup
	for _, k := range keys {
		if !strings.HasSuffix(k, "/backup.json") {
			continue
		}
		id := strings.TrimSuffix(strings.TrimPrefix(k, db+"/backups/"), "/backup.json")
		b, err := r.LoadBackup(ctx, db, id)
		if err != nil {
			return nil, err
		}
		out = append(out, *b)
	}
	// Sort by the precise start time: IDs only have one-second resolution.
	sort.Slice(out, func(i, j int) bool {
		if !out[i].StartTime.Equal(out[j].StartTime) {
			return out[i].StartTime.Before(out[j].StartTime)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// Chain returns the backups needed to restore backup id, oldest first:
// the full backup, then any differential/incrementals on top of it.
func Chain(backups []Backup, id string) ([]Backup, error) {
	byID := make(map[string]Backup, len(backups))
	for _, b := range backups {
		byID[b.ID] = b
	}
	var chain []Backup
	for cur := id; cur != ""; {
		b, ok := byID[cur]
		if !ok {
			return nil, fmt.Errorf("backup %s is missing from the repository (needed by the restore chain)", cur)
		}
		chain = append([]Backup{b}, chain...)
		if len(chain) > len(backups) {
			return nil, fmt.Errorf("backup chain for %s has a loop", id)
		}
		cur = b.Parent
	}
	if chain[0].Type != Full {
		return nil, fmt.Errorf("backup chain for %s does not start with a full backup", id)
	}
	return chain, nil
}

// ReadArchive downloads a whole archive into memory. Only use it for small
// archives such as backup_manifest; base.tar is streamed by restore.
func (r *Repo) ReadArchive(ctx context.Context, b *Backup, name string) ([]byte, error) {
	a, ok := b.Archive(name)
	if !ok {
		return nil, fmt.Errorf("backup %s has no %s", b.ID, name)
	}
	var buf bytes.Buffer
	if err := pipeline.Download(ctx, r.Store, r.Codec, a.Chunks, r.Workers, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DeleteBackup removes a backup. The manifest goes first, so if deletion is
// interrupted the leftovers are an "incomplete backup", never a broken one.
func (r *Repo) DeleteBackup(ctx context.Context, db, id string) error {
	if err := r.Store.Delete(ctx, manifestKey(db, id)); err != nil {
		return err
	}
	keys, err := r.Store.List(ctx, backupPrefix(db, id))
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := r.Store.Delete(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// IncompleteBackups returns IDs of backup folders that have chunks but no
// manifest: backups that crashed or were interrupted.
func (r *Repo) IncompleteBackups(ctx context.Context, db string) ([]string, error) {
	keys, err := r.Store.List(ctx, db+"/backups/")
	if err != nil {
		return nil, err
	}
	hasManifest := map[string]bool{}
	var ids []string
	for _, k := range keys {
		rest := strings.TrimPrefix(k, db+"/backups/")
		id, file, _ := strings.Cut(rest, "/")
		if _, seen := hasManifest[id]; !seen {
			hasManifest[id] = false
			ids = append(ids, id)
		}
		if file == "backup.json" {
			hasManifest[id] = true
		}
	}
	var out []string
	for _, id := range ids {
		if !hasManifest[id] {
			out = append(out, id)
		}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// WAL
// ---------------------------------------------------------------------------

func walKey(db, name string) string { return db + "/wal/" + name }

// PutWAL stores one WAL file (segment, partial segment or history file).
func (r *Repo) PutWAL(ctx context.Context, db, name string, plain []byte) error {
	stored, err := r.Codec.Encode(plain)
	if err != nil {
		return err
	}
	return r.Store.Put(ctx, walKey(db, name), stored)
}

// GetWAL fetches and decodes one WAL file. Returns storage.ErrNotFound if missing.
func (r *Repo) GetWAL(ctx context.Context, db, name string) ([]byte, error) {
	stored, err := r.Store.Get(ctx, walKey(db, name))
	if err != nil {
		return nil, err
	}
	return r.Codec.Decode(stored)
}

// HasWAL reports whether a WAL file exists.
func (r *Repo) HasWAL(ctx context.Context, db, name string) (bool, error) {
	return r.Store.Exists(ctx, walKey(db, name))
}

// ListWAL returns the names of all stored WAL files, sorted.
func (r *Repo) ListWAL(ctx context.Context, db string) ([]string, error) {
	keys, err := r.Store.List(ctx, db+"/wal/")
	if err != nil {
		return nil, err
	}
	names := make([]string, len(keys))
	for i, k := range keys {
		names[i] = strings.TrimPrefix(k, db+"/wal/")
	}
	return names, nil
}

// DeleteWAL removes one WAL file.
func (r *Repo) DeleteWAL(ctx context.Context, db, name string) error {
	return r.Store.Delete(ctx, walKey(db, name))
}

// WALStatus records how far WAL streaming has got. Everything before
// FlushedLSN is safely in the repository.
type WALStatus struct {
	Timeline    int32     `json:"timeline"`
	FlushedLSN  string    `json:"flushed_lsn"`
	FlushedTime time.Time `json:"flushed_time"` // server time of the newest stored WAL
	SegmentSize uint64    `json:"wal_segment_size"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// SaveStatus writes status.json.
func (r *Repo) SaveStatus(ctx context.Context, db string, s WALStatus) error {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return r.Store.Put(ctx, db+"/status.json", data)
}

// LoadStatus reads status.json, or returns nil if WAL was never streamed.
func (r *Repo) LoadStatus(ctx context.Context, db string) (*WALStatus, error) {
	data, err := r.Store.Get(ctx, db+"/status.json")
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var s WALStatus
	return &s, json.Unmarshal(data, &s)
}

// ---------------------------------------------------------------------------
// Test restores
// ---------------------------------------------------------------------------

// TestRestore is the outcome of the last scheduled test restore.
type TestRestore struct {
	BackupID   string    `json:"backup_id,omitempty"`
	FinishedAt time.Time `json:"finished_at"`
	OK         bool      `json:"ok"`
	Error      string    `json:"error,omitempty"`
}

func testRestoreKey(db string) string { return db + "/test-restore.json" }

// SaveTestRestore records the outcome of a test restore.
func (r *Repo) SaveTestRestore(ctx context.Context, db string, t TestRestore) error {
	data, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	return r.Store.Put(ctx, testRestoreKey(db), data)
}

// LoadTestRestore returns the last outcome, or nil if none was recorded.
func (r *Repo) LoadTestRestore(ctx context.Context, db string) (*TestRestore, error) {
	data, err := r.Store.Get(ctx, testRestoreKey(db))
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var t TestRestore
	return &t, json.Unmarshal(data, &t)
}

// ---------------------------------------------------------------------------
// Restore points
// ---------------------------------------------------------------------------

// RestorePoint is a named moment created with `pgbackupgo mark`
// (Postgres's pg_create_restore_point), e.g. "before-migration-42".
type RestorePoint struct {
	Name string    `json:"name"`
	LSN  string    `json:"lsn"`
	Time time.Time `json:"time"`
}

// ListRestorePoints returns named restore points, oldest first.
func (r *Repo) ListRestorePoints(ctx context.Context, db string) ([]RestorePoint, error) {
	data, err := r.Store.Get(ctx, db+"/restore-points.json")
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var points []RestorePoint
	return points, json.Unmarshal(data, &points)
}

// AddRestorePoint appends a named restore point.
func (r *Repo) AddRestorePoint(ctx context.Context, db string, p RestorePoint) error {
	points, err := r.ListRestorePoints(ctx, db)
	if err != nil {
		return err
	}
	points = append(points, p)
	data, err := json.MarshalIndent(points, "", "  ")
	if err != nil {
		return err
	}
	return r.Store.Put(ctx, db+"/restore-points.json", data)
}
