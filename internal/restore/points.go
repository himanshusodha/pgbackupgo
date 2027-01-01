package restore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// Window answers "what can I go back to?" for one database.
type Window struct {
	Database      string              `json:"database"`
	Earliest      *time.Time          `json:"earliest,omitempty"` // oldest restorable moment
	Latest        *time.Time          `json:"latest,omitempty"`   // newest restorable moment
	Backups       []Step              `json:"backups"`
	RestorePoints []repo.RestorePoint `json:"restore_points"`
	WAL           *repo.WALStatus     `json:"wal,omitempty"`
}

// Points describes the recovery window of db.
func Points(ctx context.Context, r *repo.Repo, db string) (*Window, error) {
	backups, err := r.ListBackups(ctx, db)
	if err != nil {
		return nil, err
	}
	w := &Window{Database: db, Backups: []Step{}}
	if w.WAL, err = r.LoadStatus(ctx, db); err != nil {
		return nil, err
	}
	if w.RestorePoints, err = r.ListRestorePoints(ctx, db); err != nil {
		return nil, err
	}
	if w.RestorePoints == nil {
		w.RestorePoints = []repo.RestorePoint{}
	}
	for _, b := range backups {
		w.Backups = append(w.Backups, Step{BackupID: b.ID, Type: b.Type, StopTime: b.StopTime, Size: b.Size(), Stored: b.StoredSize()})
		stop := b.StopTime
		if w.Earliest == nil || stop.Before(*w.Earliest) {
			w.Earliest = &stop
		}
		if w.Latest == nil || stop.After(*w.Latest) {
			w.Latest = &stop
		}
	}
	if w.Latest != nil && w.WAL != nil && w.WAL.FlushedTime.After(*w.Latest) {
		t := w.WAL.FlushedTime
		w.Latest = &t
	}
	return w, nil
}

// Mark creates a named restore point on the live database (for example
// before a migration), so you can later restore to exactly that moment
// with `restore --name`. The role needs permission to run
// pg_create_restore_point (superuser, or GRANT EXECUTE on the function).
func Mark(ctx context.Context, r *repo.Repo, db config.Database, name string) (repo.RestorePoint, error) {
	if name == "" || len(name) > 63 {
		return repo.RestorePoint{}, errors.New("restore point name must be 1 to 63 characters")
	}
	conn, err := pg.ConnectSQL(ctx, db.URL)
	if err != nil {
		return repo.RestorePoint{}, err
	}
	defer conn.Close(context.Background())

	res := conn.ExecParams(ctx,
		"SELECT pg_create_restore_point($1)::text, extract(epoch FROM now())::text",
		[][]byte{[]byte(name)}, nil, nil, nil).Read()
	if res.Err != nil {
		return repo.RestorePoint{}, fmt.Errorf("create restore point: %w", res.Err)
	}
	if len(res.Rows) != 1 {
		return repo.RestorePoint{}, errors.New("create restore point: no result")
	}
	secs, err := strconv.ParseFloat(string(res.Rows[0][1]), 64)
	if err != nil {
		return repo.RestorePoint{}, err
	}
	p := repo.RestorePoint{
		Name: name,
		LSN:  string(res.Rows[0][0]),
		Time: time.Unix(0, int64(secs*float64(time.Second))).UTC(),
	}
	return p, r.AddRestorePoint(ctx, db.Name, p)
}
