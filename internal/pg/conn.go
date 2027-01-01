// Package pg talks to the Postgres server being backed up.
//
// pgbackupgo connects the same way a standby server does: a "replication"
// connection. Over it we can take base backups (BASE_BACKUP) and stream WAL
// (START_REPLICATION) using nothing but a connection URL; no agent runs on
// the database server. The role needs the REPLICATION attribute, and
// pg_hba.conf must allow it to connect to the "replication" database.
package pg

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
)

// MinVersion is the oldest Postgres we support (server_version_num).
// Version 15 introduced the base backup protocol format we read.
const MinVersion = 150000

// IncrementalVersion is the first Postgres that can take incremental
// (and therefore differential) backups over a replication connection.
const IncrementalVersion = 170000

// Info describes the server, as reported at connection time.
type Info struct {
	SystemID      string // unique ID of the cluster (changes after initdb)
	Timeline      int32  // current timeline
	XLogPos       uint64 // current WAL write position
	ServerVersion int    // e.g. 170004
	SegmentSize   uint64 // bytes per WAL segment, usually 16 MB
}

// ConnectReplication opens a physical replication connection.
func ConnectReplication(ctx context.Context, url string) (*pgconn.PgConn, error) {
	return connect(ctx, url, true)
}

// ConnectSQL opens a normal connection for running SQL (used by doctor and
// for named restore points).
func ConnectSQL(ctx context.Context, url string) (*pgconn.PgConn, error) {
	return connect(ctx, url, false)
}

func connect(ctx context.Context, url string, replication bool) (*pgconn.PgConn, error) {
	cfg, err := pgconn.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("invalid database url: %w", err)
	}
	if replication {
		cfg.RuntimeParams["replication"] = "true"
	}
	if cfg.RuntimeParams["application_name"] == "" {
		cfg.RuntimeParams["application_name"] = "pgbackupgo"
	}
	// When a read times out, only interrupt the read. The default handler
	// would also send a cancel request, which is wrong for a long-lived
	// replication stream that we poll with short deadlines.
	cfg.BuildContextWatcherHandler = func(c *pgconn.PgConn) ctxwatch.Handler {
		return &pgconn.DeadlineContextWatcherHandler{Conn: c.Conn()}
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to %s:%d: %w", cfg.Host, cfg.Port, err)
	}
	return conn, nil
}

// Identify returns server information (works on a replication connection).
func Identify(ctx context.Context, conn *pgconn.PgConn) (Info, error) {
	sys, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		return Info{}, fmt.Errorf("IDENTIFY_SYSTEM: %w", err)
	}
	info := Info{SystemID: sys.SystemID, Timeline: sys.Timeline, XLogPos: uint64(sys.XLogPos)}

	v, err := Show(ctx, conn, "server_version_num")
	if err != nil {
		return info, err
	}
	if info.ServerVersion, err = strconv.Atoi(v); err != nil {
		return info, fmt.Errorf("unexpected server_version_num %q", v)
	}
	seg, err := Show(ctx, conn, "wal_segment_size")
	if err != nil {
		return info, err
	}
	if info.SegmentSize, err = ParseSize(seg); err != nil {
		return info, err
	}
	return info, nil
}

var settingRe = regexp.MustCompile(`^[a-z_]+$`)

// Show returns the value of a server setting ("SHOW name"), which is
// allowed on both replication and normal connections.
func Show(ctx context.Context, conn *pgconn.PgConn, name string) (string, error) {
	if !settingRe.MatchString(name) {
		return "", fmt.Errorf("invalid setting name %q", name)
	}
	rows, err := Query(ctx, conn, "SHOW "+name)
	if err != nil {
		return "", fmt.Errorf("SHOW %s: %w", name, err)
	}
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] == nil {
		return "", fmt.Errorf("SHOW %s: unexpected result", name)
	}
	return *rows[0][0], nil
}

// Query runs a simple-protocol command and returns the rows of its last
// result as text. NULL values are nil.
func Query(ctx context.Context, conn *pgconn.PgConn, sql string) ([][]*string, error) {
	results, err := conn.Exec(ctx, sql).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, nil
	}
	last := results[len(results)-1]
	if last.Err != nil {
		return nil, last.Err
	}
	rows := make([][]*string, len(last.Rows))
	for i, r := range last.Rows {
		rows[i] = make([]*string, len(r))
		for j, v := range r {
			if v != nil {
				s := string(v)
				rows[i][j] = &s
			}
		}
	}
	return rows, nil
}

// ParseSize reads Postgres size strings like "16MB", "1GB" or "8192kB".
func ParseSize(s string) (uint64, error) {
	units := []struct {
		suffix string
		mult   uint64
	}{{"kB", 1 << 10}, {"MB", 1 << 20}, {"GB", 1 << 30}, {"TB", 1 << 40}, {"B", 1}}
	for _, u := range units {
		if n, ok := strings.CutSuffix(s, u.suffix); ok {
			v, err := strconv.ParseUint(strings.TrimSpace(n), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("invalid size %q", s)
			}
			return v * u.mult, nil
		}
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return v, nil
}

// Slot describes a replication slot.
type Slot struct {
	Exists     bool
	RestartLSN uint64 // oldest WAL the server keeps for us
	Timeline   int32
}

// ReadSlot looks up a physical replication slot (READ_REPLICATION_SLOT).
// Slot names are validated by the config package, so they are safe to embed.
func ReadSlot(ctx context.Context, conn *pgconn.PgConn, name string) (Slot, error) {
	rows, err := Query(ctx, conn, "READ_REPLICATION_SLOT "+name)
	if err != nil {
		return Slot{}, fmt.Errorf("READ_REPLICATION_SLOT: %w", err)
	}
	// One row: slot_type, restart_lsn, restart_tli. All NULL if missing.
	if len(rows) != 1 || len(rows[0]) != 3 || rows[0][0] == nil {
		return Slot{}, nil
	}
	s := Slot{Exists: true}
	if rows[0][1] != nil {
		lsn, err := pglogrepl.ParseLSN(*rows[0][1])
		if err != nil {
			return s, err
		}
		s.RestartLSN = uint64(lsn)
	}
	if rows[0][2] != nil {
		tli, err := strconv.Atoi(*rows[0][2])
		if err != nil {
			return s, err
		}
		s.Timeline = int32(tli)
	}
	return s, nil
}

// EnsureSlot creates the physical slot if it doesn't exist yet. RESERVE_WAL
// makes the server keep WAL from this moment on, until we confirm we have
// stored it. Returns true if the slot was just created.
func EnsureSlot(ctx context.Context, conn *pgconn.PgConn, name string) (bool, error) {
	s, err := ReadSlot(ctx, conn, name)
	if err != nil {
		return false, err
	}
	if s.Exists {
		return false, nil
	}
	if _, err := Query(ctx, conn, "CREATE_REPLICATION_SLOT "+name+" PHYSICAL RESERVE_WAL"); err != nil {
		return false, fmt.Errorf("create replication slot %s: %w", name, err)
	}
	return true, nil
}

// ErrSlotActive means the slot is in use and cannot be dropped.
var ErrSlotActive = errors.New("the replication slot is in use: stop `pgbackupgo run` (and wal-stream) first")

// SlotUsage says how much WAL the server is holding for a slot.
type SlotUsage struct {
	Exists bool
	Lost   bool   // the server gave the slot up (max_slot_wal_keep_size): WAL is gone
	Held   uint64 // bytes of WAL kept because of this slot
}

// usage computes SlotUsage from the slot and the server's WAL position.
func usage(s Slot, position uint64) SlotUsage {
	u := SlotUsage{Exists: s.Exists, Lost: s.Exists && s.RestartLSN == 0}
	if s.RestartLSN != 0 && position > s.RestartLSN {
		u.Held = position - s.RestartLSN
	}
	return u
}

// MeasureSlot connects to the server and reports on the slot. It needs only a
// replication connection.
func MeasureSlot(ctx context.Context, url, name string) (SlotUsage, error) {
	conn, err := ConnectReplication(ctx, url)
	if err != nil {
		return SlotUsage{}, err
	}
	defer conn.Close(context.Background())
	sys, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		return SlotUsage{}, fmt.Errorf("IDENTIFY_SYSTEM: %w", err)
	}
	slot, err := ReadSlot(ctx, conn, name)
	if err != nil {
		return SlotUsage{}, err
	}
	return usage(slot, uint64(sys.XLogPos)), nil
}

// DropSlot removes the slot, so the server stops keeping WAL for us.
func DropSlot(ctx context.Context, conn *pgconn.PgConn, name string) error {
	_, err := Query(ctx, conn, "DROP_REPLICATION_SLOT "+name)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55006" { // object_in_use
		return ErrSlotActive
	}
	return err
}

// IsStandby reports whether the server behind conn is a hot standby.
func IsStandby(conn *pgconn.PgConn) bool {
	return conn.ParameterStatus("in_hot_standby") == "on"
}
