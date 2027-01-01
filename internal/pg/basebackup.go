package pg

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// BaseBackupOptions controls one BASE_BACKUP command.
type BaseBackupOptions struct {
	Label          string
	FastCheckpoint bool  // start now instead of waiting for the next checkpoint
	MaxRateKB      int32 // throttle, kB/s (0 = unlimited)

	// Incremental asks for only the pages changed since the backup whose
	// Postgres manifest is ParentManifest (Postgres 17+, summarize_wal = on).
	Incremental    bool
	ParentManifest []byte
}

// BaseBackupResult is what Postgres reports about a finished base backup.
type BaseBackupResult struct {
	StartLSN uint64
	StopLSN  uint64
	Timeline int32
	Manifest []byte // Postgres's backup_manifest (JSON list of files)

	Tablespaces []pglogrepl.BaseBackupTablespace // extra tablespaces, if any
}

// OpenArchive is called once per archive in the backup ("base.tar" for the
// data directory, "<oid>.tar" per extra tablespace). The returned writer
// receives the archive's bytes and is closed when the archive ends.
type OpenArchive func(name string) (io.WriteCloser, error)

// BaseBackup runs BASE_BACKUP on a replication connection and streams every
// archive to open().
//
// The backup includes the WAL written while it ran (the WAL option), so each
// backup can be restored on its own even if WAL streaming was not running.
//
// Protocol (Postgres 15+): after two small result sets (start position and
// tablespace list), the server sends one COPY stream. Each CopyData message
// starts with a type byte:
//
//	'n'  a new archive begins (name, tablespace path)
//	'd'  archive or manifest data
//	'm'  the manifest begins
//	'p'  progress report
//
// Then a final result set with the stop position.
func BaseBackup(ctx context.Context, conn *pgconn.PgConn, opts BaseBackupOptions, open OpenArchive) (BaseBackupResult, error) {
	var result BaseBackupResult

	if opts.Incremental {
		// Tell the server which backup to compare against.
		if err := pglogrepl.UploadManifest(ctx, conn, bytes.NewReader(opts.ParentManifest)); err != nil {
			return result, err
		}
	}

	start, err := pglogrepl.StartBaseBackup(ctx, conn, pglogrepl.BaseBackupOptions{
		Label:         opts.Label,
		Fast:          opts.FastCheckpoint,
		WAL:           true, // include WAL needed to make this backup consistent
		NoWait:        true, // don't wait for WAL archiving; we stream WAL ourselves
		MaxRate:       opts.MaxRateKB,
		TablespaceMap: true,
		Manifest:      true,
		Incremental:   opts.Incremental,
	})
	if err != nil {
		return result, fmt.Errorf("BASE_BACKUP: %w", err)
	}
	result.StartLSN = uint64(start.LSN)
	result.Timeline = start.TimelineID
	result.Tablespaces = start.Tablespaces

	var (
		current  io.WriteCloser // archive being received
		manifest bytes.Buffer
		inManif  bool // true once 'm' arrived: 'd' now means manifest data
	)
	closeCurrent := func() error {
		if current == nil {
			return nil
		}
		err := current.Close()
		current = nil
		return err
	}
	defer closeCurrent() // on early return, still release the writer

	for {
		msg, err := conn.ReceiveMessage(ctx)
		if err != nil {
			return result, fmt.Errorf("receive backup data: %w", err)
		}
		switch m := msg.(type) {
		case *pgproto3.CopyOutResponse, *pgproto3.NoticeResponse:
			// start of the stream / informational: nothing to do

		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				continue
			}
			switch m.Data[0] {
			case 'n': // new archive: "name\0tablespace-path\0"
				if err := closeCurrent(); err != nil {
					return result, err
				}
				name, _, _ := bytes.Cut(m.Data[1:], []byte{0})
				if current, err = open(string(name)); err != nil {
					return result, err
				}
			case 'm': // the manifest follows
				if err := closeCurrent(); err != nil {
					return result, err
				}
				inManif = true
			case 'd':
				if inManif {
					manifest.Write(m.Data[1:])
				} else if current != nil {
					if _, err := current.Write(m.Data[1:]); err != nil {
						return result, err
					}
				} else {
					return result, fmt.Errorf("backup data arrived before any archive header")
				}
			case 'p': // progress report: ignored
			default:
				return result, fmt.Errorf("unexpected backup message type %q", m.Data[0])
			}

		case *pgproto3.CopyDone:
			if err := closeCurrent(); err != nil {
				return result, err
			}
			end, err := pglogrepl.FinishBaseBackup(ctx, conn)
			if err != nil {
				return result, fmt.Errorf("finish backup: %w", err)
			}
			result.StopLSN = uint64(end.LSN)
			result.Manifest = manifest.Bytes()
			return result, nil

		case *pgproto3.ErrorResponse:
			return result, pgconn.ErrorResponseToPgError(m)

		default:
			return result, fmt.Errorf("unexpected message during backup: %T", msg)
		}
	}
}
