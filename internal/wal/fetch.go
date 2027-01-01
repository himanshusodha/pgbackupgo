package wal

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

// ErrNotFound tells Postgres (through a non-zero exit code) that a WAL file
// doesn't exist. During recovery this is normal: it is how Postgres learns
// it has reached the end of the available WAL.
var ErrNotFound = errors.New("WAL file not in repository")

// Fetch copies one WAL file from the repository to dest. It backs
// Postgres's restore_command during a restore:
//
//	restore_command = 'pgbackupgo wal-fetch shop %f %p'
//
// If only a ".partial" version of a segment exists (the segment that was
// still being written when streaming stopped), it is returned under the
// normal name. It is full segment size with zeros after the last record,
// and Postgres treats those zeros as the end of WAL.
func Fetch(ctx context.Context, r *repo.Repo, db, name, dest string) error {
	var candidates []string
	switch {
	case repo.IsHistoryFile(name):
		candidates = []string{name}
	default:
		if _, _, partial, ok := repo.ParseSegmentName(name, 16<<20); !ok || partial {
			return ErrNotFound // backup history files, etc.: we never store them
		}
		candidates = []string{name, name + ".partial"}
	}

	for _, c := range candidates {
		data, err := r.GetWAL(ctx, db, c)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		return writeFileAtomic(dest, data)
	}
	return ErrNotFound
}

// writeFileAtomic writes to a temp file and renames it, so Postgres never
// reads a half-written WAL file.
func writeFileAtomic(dest string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".pgbackupgo-wal-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), dest)
}
