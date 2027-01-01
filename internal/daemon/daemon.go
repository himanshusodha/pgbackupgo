// Package daemon is `pgbackupgo run`: the long-running process that keeps
// backups happening without anyone watching.
//
// For every configured database it:
//   - streams WAL continuously (one wal.Streamer each),
//   - takes full/differential/incremental backups on schedule,
//   - applies retention after each backup,
//   - watches how much WAL the replication slot holds,
//   - now and then restores the newest backup to prove it works (optional),
//
// and it serves an HTTP API to see what is going on and to trigger backups,
// verification and restores.
package daemon

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/lock"
	"github.com/himanshusodha/pgbackupgo/internal/notify"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/wal"
)

// Options tunes the daemon. Zero values get sensible defaults.
type Options struct {
	Log           *slog.Logger
	Binary        string        // path of this executable, for restore_command
	SchedulerTick time.Duration // how often schedules are checked (default 1 minute)
	Version       string        // reported in the metrics
	Lock          lock.Options  // repository lock timing; zero is the default
}

// Daemon runs streaming, scheduling and the HTTP API.
type Daemon struct {
	cfg  *config.Config
	repo *repo.Repo
	opts Options
	log  *slog.Logger
	jobs *Jobs

	stats    *stats
	redactor notify.Redactor

	mu        sync.Mutex
	streamers map[string]*wal.Streamer // by database name, set by Run
}

// New creates a daemon. Nothing starts until Run.
func New(cfg *config.Config, r *repo.Repo, opts Options) *Daemon {
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	if opts.SchedulerTick <= 0 {
		opts.SchedulerTick = time.Minute
	}
	return &Daemon{cfg: cfg, repo: r, opts: opts, log: opts.Log, jobs: NewJobs(), streamers: map[string]*wal.Streamer{},
		stats: newStats(), redactor: notify.NewRedactor(cfg)}
}

// Run starts everything and blocks until ctx is cancelled (Ctrl-C/SIGTERM),
// then shuts down in order: stop accepting requests, let streamers upload
// their last partial segment, wait for running jobs.
func (d *Daemon) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, db := range d.cfg.Databases {
		s := wal.NewStreamer(d.repo, db, d.log)
		d.mu.Lock()
		d.streamers[db.Name] = s
		d.mu.Unlock()
		wg.Go(func() { s.Run(ctx) })
	}
	wg.Go(func() { d.runScheduler(ctx) })
	wg.Go(func() { d.runMonitor(ctx) })
	if d.cfg.TestRestore.Every.Duration > 0 {
		wg.Go(func() { d.runTestRestores(ctx) })
	}

	srv := &http.Server{Addr: d.cfg.API.Listen, Handler: d.Handler(ctx), ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	d.log.Info("pgbackupgo running", "api", "http://"+d.cfg.API.Listen, "databases", len(d.cfg.Databases))

	var err error
	select {
	case <-ctx.Done():
	case err = <-serveErr: // e.g. the port is already in use
	}

	d.log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	wg.Wait()
	d.jobs.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

// streamer returns the WAL streamer for db, or nil if not running.
func (d *Daemon) streamer(db string) *wal.Streamer {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.streamers[db]
}
