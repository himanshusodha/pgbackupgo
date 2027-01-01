package wal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pg"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// statusInterval is how often we report our position to Postgres, even
// when nothing happens. Postgres drops replication clients that stay silent
// longer than wal_sender_timeout (60s by default).
const statusInterval = 10 * time.Second

// Status is a snapshot of a streamer, shown by `status` and the HTTP API.
type Status struct {
	State       string    `json:"state"` // starting, streaming, reconnecting, stopped
	Timeline    int32     `json:"timeline"`
	ReceivedLSN string    `json:"received_lsn"` // received from Postgres
	FlushedLSN  string    `json:"flushed_lsn"`  // safely stored in the repository
	FlushedTime time.Time `json:"flushed_time"` // server time of the newest stored WAL
	LastError   string    `json:"last_error,omitempty"`
	Since       time.Time `json:"since"` // when State last changed
}

// Streamer continuously copies one database's WAL into the repository.
type Streamer struct {
	repo *repo.Repo
	db   config.Database
	log  *slog.Logger

	mu     sync.Mutex
	status Status
}

// NewStreamer creates a streamer for db. Call Run to start it.
func NewStreamer(r *repo.Repo, db config.Database, log *slog.Logger) *Streamer {
	if log == nil {
		log = slog.Default()
	}
	return &Streamer{repo: r, db: db, log: log.With("database", db.Name),
		status: Status{State: "starting", Since: time.Now().UTC()}}
}

// Status returns the current state (safe to call from any goroutine).
func (s *Streamer) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *Streamer) update(f func(*Status)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.status.State
	f(&s.status)
	if s.status.State != old {
		s.status.Since = time.Now().UTC()
	}
}

// Run streams until ctx is cancelled, reconnecting after errors with an
// increasing delay (1s, 2s, 4s ... capped at 30s).
func (s *Streamer) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		err := s.streamOnce(ctx)
		if ctx.Err() != nil {
			s.update(func(st *Status) { st.State = "stopped" })
			return nil
		}
		if err == nil {
			backoff = time.Second // clean end (e.g. timeline switch): reconnect now
			continue
		}
		s.log.Warn("WAL streaming interrupted, will reconnect", "error", err, "in", backoff)
		s.update(func(st *Status) { st.State = "reconnecting"; st.LastError = err.Error() })
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			s.update(func(st *Status) { st.State = "stopped" })
			return nil
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

// streamOnce connects, streams until an error or the end of a timeline,
// and returns. Everything it needs to resume is on the server (the slot)
// and in the repository, so a restart never loses track.
func (s *Streamer) streamOnce(ctx context.Context) error {
	conn, err := pg.ConnectReplication(ctx, s.db.URL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())

	info, err := pg.Identify(ctx, conn)
	if err != nil {
		return err
	}
	if info.ServerVersion < pg.MinVersion {
		return fmt.Errorf("Postgres %d is too old: pgbackupgo needs 15 or newer", info.ServerVersion/10000)
	}
	created, err := pg.EnsureSlot(ctx, conn, s.db.Slot)
	if err != nil {
		return err
	}
	if created {
		s.log.Info("created replication slot", "slot", s.db.Slot)
	}
	slot, err := pg.ReadSlot(ctx, conn, s.db.Slot)
	if err != nil {
		return err
	}

	// Restores need the history file of every timeline to follow failovers.
	if err := s.saveHistoryFiles(ctx, conn, info.Timeline); err != nil {
		return err
	}

	// Resume from the slot: the server kept everything from RestartLSN on.
	// We start at the beginning of that segment so the file we upload is whole.
	timeline, startLSN := slot.Timeline, slot.RestartLSN
	if timeline == 0 {
		timeline = info.Timeline
	}
	if startLSN == 0 {
		startLSN = info.XLogPos
	}
	segSize := info.SegmentSize
	startLSN -= startLSN % segSize

	err = pglogrepl.StartReplication(ctx, conn, s.db.Slot, pglogrepl.LSN(startLSN),
		pglogrepl.StartReplicationOptions{Timeline: timeline, Mode: pglogrepl.PhysicalReplication})
	if err != nil {
		return fmt.Errorf("START_REPLICATION: %w", err)
	}
	s.log.Info("WAL streaming started", "timeline", timeline, "from", repo.FormatLSN(startLSN))

	st := &streamState{
		s:        s,
		conn:     conn,
		buf:      newSegmentBuffer(uint32(timeline), startLSN, segSize),
		flushed:  startLSN,
		timeline: timeline,
		segSize:  segSize,
	}
	s.update(func(x *Status) { x.State = "streaming"; x.Timeline = timeline; x.LastError = "" })
	return st.loop(ctx)
}

// saveHistoryFiles uploads timeline history files we don't have yet.
func (s *Streamer) saveHistoryFiles(ctx context.Context, conn *pgconn.PgConn, current int32) error {
	for tli := int32(2); tli <= current; tli++ {
		name := repo.HistoryName(uint32(tli))
		if ok, err := s.repo.HasWAL(ctx, s.db.Name, name); err != nil || ok {
			if err != nil {
				return err
			}
			continue
		}
		h, err := pglogrepl.TimelineHistory(ctx, conn, tli)
		if err != nil {
			return fmt.Errorf("TIMELINE_HISTORY %d: %w", tli, err)
		}
		if err := s.repo.PutWAL(ctx, s.db.Name, name, h.Content); err != nil {
			return err
		}
	}
	return nil
}

// streamState holds the moving parts of one streaming session.
type streamState struct {
	s        *Streamer
	conn     *pgconn.PgConn
	buf      *segmentBuffer
	timeline int32
	segSize  uint64

	flushed       uint64    // everything before this is in the repository
	lastServerAt  time.Time // server timestamp of the newest WAL received
	partialSent   bool      // the current segment has a .partial upload
	lastPartial   time.Time
	nextStatusMsg time.Time
}

func (st *streamState) loop(ctx context.Context) error {
	st.lastPartial = time.Now()
	for {
		// Wake up at least when the next partial upload or status message is due.
		wake := min(st.lastPartial.Add(st.s.db.PartialFlush.Duration).Sub(time.Now()), time.Until(st.nextStatusMsg))
		rctx, cancel := context.WithTimeout(ctx, max(wake, 10*time.Millisecond))
		msg, err := st.conn.ReceiveMessage(rctx)
		cancel()

		if err != nil && !pgconn.Timeout(err) {
			if ctx.Err() != nil {
				// Shutting down: save what we have before leaving.
				return st.flushPartial(context.Background())
			}
			return fmt.Errorf("receive WAL: %w", err)
		}
		if err == nil {
			done, err := st.handle(ctx, msg)
			if err != nil || done {
				return err
			}
		}
		if err := st.periodic(ctx); err != nil {
			return err
		}
	}
}

// handle processes one message. done=true means the server ended the stream.
func (st *streamState) handle(ctx context.Context, msg pgproto3.BackendMessage) (bool, error) {
	switch m := msg.(type) {
	case *pgproto3.CopyData:
		if len(m.Data) == 0 {
			return false, nil
		}
		switch m.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			ka, err := pglogrepl.ParsePrimaryKeepaliveMessage(m.Data[1:])
			if err != nil {
				return false, err
			}
			if ka.ReplyRequested {
				st.nextStatusMsg = time.Time{} // answer right away
			}
		case pglogrepl.XLogDataByteID:
			x, err := pglogrepl.ParseXLogData(m.Data[1:])
			if err != nil {
				return false, err
			}
			return false, st.receive(ctx, x)
		}
		return false, nil

	case *pgproto3.CopyDone:
		// The server finished this timeline (the database was promoted or
		// restored). Save what we have; the next connection follows the new one.
		st.s.log.Info("timeline ended, switching", "timeline", st.timeline)
		if err := st.flushPartial(ctx); err != nil {
			return true, err
		}
		_, _ = pglogrepl.SendStandbyCopyDone(ctx, st.conn)
		return true, nil

	case *pgproto3.ErrorResponse:
		return true, pgconn.ErrorResponseToPgError(m)
	}
	return false, nil
}

// receive adds WAL bytes and uploads every segment they complete.
func (st *streamState) receive(ctx context.Context, x pglogrepl.XLogData) error {
	done, err := st.buf.write(uint64(x.WALStart), x.WALData)
	if err != nil {
		return err
	}
	st.lastServerAt = x.ServerTime
	for _, seg := range done {
		if err := st.s.repo.PutWAL(ctx, st.s.db.Name, seg.Name, seg.Data); err != nil {
			return fmt.Errorf("upload WAL %s: %w", seg.Name, err)
		}
		if st.partialSent {
			// The complete file replaces the partial one.
			_ = st.s.repo.DeleteWAL(ctx, st.s.db.Name, seg.Name+".partial")
			st.partialSent = false
		}
		if err := st.markFlushed(ctx, seg.End); err != nil {
			return err
		}
	}
	return nil
}

// periodic uploads the partial segment and sends status messages when due.
func (st *streamState) periodic(ctx context.Context) error {
	if time.Since(st.lastPartial) >= st.s.db.PartialFlush.Duration {
		if err := st.flushPartial(ctx); err != nil {
			return err
		}
	}
	if time.Now().After(st.nextStatusMsg) {
		return st.sendStatus(ctx)
	}
	return nil
}

// flushPartial uploads the segment being filled, if it has new data.
func (st *streamState) flushPartial(ctx context.Context) error {
	st.lastPartial = time.Now()
	if st.buf.end <= st.flushed {
		return nil // nothing new since the last upload
	}
	name := st.buf.name() + ".partial"
	if err := st.s.repo.PutWAL(ctx, st.s.db.Name, name, st.buf.data); err != nil {
		return fmt.Errorf("upload WAL %s: %w", name, err)
	}
	st.partialSent = true
	return st.markFlushed(ctx, st.buf.end)
}

// markFlushed records that WAL up to lsn is stored, then tells Postgres it
// may recycle it. The order matters: storage first, acknowledgement second.
func (st *streamState) markFlushed(ctx context.Context, lsn uint64) error {
	st.flushed = lsn
	status := repo.WALStatus{
		Timeline:    st.timeline,
		FlushedLSN:  repo.FormatLSN(lsn),
		FlushedTime: st.lastServerAt.UTC(),
		SegmentSize: st.segSize,
		UpdatedAt:   time.Now().UTC(),
	}
	if err := st.s.repo.SaveStatus(ctx, st.s.db.Name, status); err != nil {
		return err
	}
	st.s.update(func(x *Status) {
		x.FlushedLSN = status.FlushedLSN
		x.FlushedTime = status.FlushedTime
		x.ReceivedLSN = repo.FormatLSN(st.buf.end)
	})
	return st.sendStatus(ctx)
}

// sendStatus reports our positions to Postgres. WALFlushPosition is what
// the slot advances to, so it must only ever be WAL that is truly stored.
func (st *streamState) sendStatus(ctx context.Context) error {
	st.nextStatusMsg = time.Now().Add(statusInterval)
	st.s.update(func(x *Status) { x.ReceivedLSN = repo.FormatLSN(st.buf.end) })
	err := pglogrepl.SendStandbyStatusUpdate(ctx, st.conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: pglogrepl.LSN(st.buf.end),
		WALFlushPosition: pglogrepl.LSN(st.flushed),
		WALApplyPosition: pglogrepl.LSN(st.flushed),
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("send status to server: %w", err)
	}
	return nil
}
