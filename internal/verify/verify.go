// Package verify checks that backups in the repository are intact and
// restorable, without restoring them.
//
// Two checks:
//   - every chunk of every backup is present (quick), or downloaded,
//     decrypted and hash-checked (deep);
//   - WAL is continuous from the oldest backup to the newest segment, so
//     any moment in between can really be restored.
package verify

import (
	"context"
	"fmt"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// maxListed caps how many missing WAL segments a report names.
const maxListed = 50

// Report is the result of verifying one database.
type Report struct {
	Database     string         `json:"database"`
	Deep         bool           `json:"deep"`
	CheckedAt    time.Time      `json:"checked_at"`
	Backups      []BackupResult `json:"backups"`
	WALSegments  int            `json:"wal_segments"`
	MissingWAL   []string       `json:"missing_wal"` // first few gaps
	MissingCount int            `json:"missing_count"`
	OK           bool           `json:"ok"`
}

// BackupResult is the verdict for one backup.
type BackupResult struct {
	ID       string   `json:"id"`
	Chunks   int      `json:"chunks"`
	Problems []string `json:"problems,omitempty"`
	OK       bool     `json:"ok"`
}

// Run verifies db. With deep=true every chunk is downloaded and checked,
// which reads the whole repository; without it, only presence is checked.
func Run(ctx context.Context, r *repo.Repo, db string, deep bool) (*Report, error) {
	rep := &Report{Database: db, Deep: deep, CheckedAt: time.Now().UTC(), OK: true,
		Backups: []BackupResult{}, MissingWAL: []string{}}

	backups, err := r.ListBackups(ctx, db)
	if err != nil {
		return nil, err
	}
	for _, b := range backups {
		res := checkBackup(ctx, r, backups, b, deep)
		rep.Backups = append(rep.Backups, res)
		rep.OK = rep.OK && res.OK
	}

	wal, err := r.ListWAL(ctx, db)
	if err != nil {
		return nil, err
	}
	missing, segments := walGaps(backups, wal)
	rep.WALSegments = segments
	rep.MissingCount = len(missing)
	if len(missing) > maxListed {
		missing = missing[:maxListed]
	}
	rep.MissingWAL = append(rep.MissingWAL, missing...)
	if rep.MissingCount > 0 {
		rep.OK = false
	}
	return rep, nil
}

func checkBackup(ctx context.Context, r *repo.Repo, all []repo.Backup, b repo.Backup, deep bool) BackupResult {
	res := BackupResult{ID: b.ID, OK: true}
	problem := func(format string, args ...any) {
		res.OK = false
		res.Problems = append(res.Problems, fmt.Sprintf(format, args...))
	}
	if _, err := repo.Chain(all, b.ID); err != nil {
		problem("%v", err)
	}
	if _, ok := b.Archive("base.tar"); !ok {
		problem("no base.tar archive")
	}
	for _, a := range b.Archives {
		for _, c := range a.Chunks {
			res.Chunks++
			if deep {
				if err := pipeline.VerifyChunk(ctx, r.Store, r.Codec, c); err != nil {
					problem("%v", err)
				}
				continue
			}
			ok, err := r.Store.Exists(ctx, c.Key)
			if err != nil {
				problem("check %s: %v", c.Key, err)
			} else if !ok {
				problem("missing chunk %s", c.Key)
			}
		}
	}
	return res
}

// walGaps lists segments missing between the oldest backup's start and the
// newest stored segment. A segment present on any timeline counts, and a
// ".partial" counts for the segment it belongs to.
func walGaps(backups []repo.Backup, wal []string) (missing []string, segments int) {
	if len(backups) == 0 {
		return nil, 0
	}
	oldest := backups[0]
	segSize := oldest.SegmentSize
	start, err := repo.ParseLSN(oldest.StartLSN)
	if err != nil || segSize == 0 {
		return nil, 0
	}
	first := repo.SegmentNo(start, segSize)

	have := map[uint64]bool{}
	var last uint64
	var lastTimeline uint32
	for _, n := range wal {
		tli, segNo, _, ok := repo.ParseSegmentName(n, segSize)
		if !ok {
			continue
		}
		segments++
		have[segNo] = true
		if segNo >= last {
			last, lastTimeline = segNo, tli
		}
	}
	if segments == 0 {
		return nil, 0 // WAL streaming never ran: backups are still restorable on their own
	}
	for s := first; s < last; s++ {
		if !have[s] {
			missing = append(missing, repo.SegmentName(lastTimeline, s, segSize))
		}
	}
	return missing, segments
}
