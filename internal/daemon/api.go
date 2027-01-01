package daemon

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/lock"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/restore"
	"github.com/himanshusodha/pgbackupgo/internal/verify"
	"github.com/himanshusodha/pgbackupgo/internal/wal"
)

// Handler returns the HTTP API. Long operations (backup, restore, verify)
// start a job and answer 202 with the job; poll GET /api/v1/jobs/{id}.
//
//	GET  /healthz
//	GET  /metrics                               Prometheus text format
//	GET  /api/v1/databases
//	GET  /api/v1/databases/{db}/backups
//	POST /api/v1/databases/{db}/backups          {"type": "full|diff|incr"}
//	GET  /api/v1/databases/{db}/restore-points
//	POST /api/v1/databases/{db}/restore-points   {"name": "before-migration"}
//	POST /api/v1/databases/{db}/restore-plan     {"time": "RFC3339"} or {"name": "..."}
//	POST /api/v1/databases/{db}/restore          {"target_dir": "/path", "time"|"name": ...}
//	POST /api/v1/databases/{db}/verify           {"deep": false}
//	GET  /api/v1/jobs
//	GET  /api/v1/jobs/{id}
//
// jobCtx is the context jobs run under (the daemon's lifetime), so a job
// isn't cancelled when the HTTP request that started it ends.
func (d *Daemon) Handler(jobCtx context.Context) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	api := http.NewServeMux()
	api.HandleFunc("GET /api/v1/databases", d.listDatabases)
	api.HandleFunc("GET /api/v1/databases/{db}/backups", d.withDB(d.listBackups))
	api.HandleFunc("POST /api/v1/databases/{db}/backups", d.withDB(d.jobHandler(jobCtx, d.createBackup)))
	api.HandleFunc("GET /api/v1/databases/{db}/restore-points", d.withDB(d.restorePoints))
	api.HandleFunc("POST /api/v1/databases/{db}/restore-points", d.withDB(d.markRestorePoint))
	api.HandleFunc("POST /api/v1/databases/{db}/restore-plan", d.withDB(d.restorePlan))
	api.HandleFunc("POST /api/v1/databases/{db}/restore", d.withDB(d.jobHandler(jobCtx, d.startRestore)))
	api.HandleFunc("POST /api/v1/databases/{db}/verify", d.withDB(d.jobHandler(jobCtx, d.startVerify)))
	api.HandleFunc("GET /api/v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, d.jobs.List())
	})
	api.HandleFunc("GET /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		job, ok := d.jobs.Get(r.PathValue("id"))
		if !ok {
			writeError(w, http.StatusNotFound, "no such job")
			return
		}
		writeJSON(w, http.StatusOK, job)
	})
	mux.Handle("/api/", d.requireToken(api))
	// Metrics name databases and their state: same protection as the API.
	mux.Handle("GET /metrics", d.requireToken(http.HandlerFunc(d.metrics)))
	return mux
}

// requireToken checks "Authorization: Bearer <token>" when api.token is set.
func (d *Daemon) requireToken(next http.Handler) http.Handler {
	token := d.cfg.API.Token
	if token == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
			writeError(w, http.StatusUnauthorized, "missing or wrong API token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// dbHandler is a handler that already knows which database was requested.
type dbHandler func(w http.ResponseWriter, r *http.Request, db *config.Database)

// withDB resolves {db} in the path, answering 404 for unknown names.
func (d *Daemon) withDB(h dbHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		db, err := d.cfg.Database(r.PathValue("db"))
		if err != nil {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		h(w, r, db)
	}
}

// jobStarter starts a background job for a request.
type jobStarter func(ctx context.Context, r *http.Request, db *config.Database) (Job, error)

// jobHandler turns a jobStarter into a handler answering 202 + the job.
func (d *Daemon) jobHandler(jobCtx context.Context, start jobStarter) dbHandler {
	return func(w http.ResponseWriter, r *http.Request, db *config.Database) {
		job, err := start(jobCtx, r, db)
		var bad badRequest
		switch {
		case errors.As(err, &bad):
			writeError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, ErrBusy) || errors.Is(err, lock.ErrHeld):
			writeError(w, http.StatusConflict, err.Error())
		case err != nil:
			writeError(w, http.StatusInternalServerError, err.Error())
		default:
			w.Header().Set("Location", "/api/v1/jobs/"+job.ID)
			writeJSON(w, http.StatusAccepted, job)
		}
	}
}

// databaseStatus is one entry of GET /api/v1/databases.
type databaseStatus struct {
	Name       string        `json:"name"`
	Streaming  *wal.Status   `json:"streaming,omitempty"`
	Backups    int           `json:"backups"`
	LastBackup *restore.Step `json:"last_backup,omitempty"`
	Schedule   schedule      `json:"schedule"`
	BusyJob    bool          `json:"busy"`
}

type schedule struct {
	FullEvery config.Duration `json:"full_every"`
	DiffEvery config.Duration `json:"diff_every"`
	IncrEvery config.Duration `json:"incr_every"`
	KeepFull  int             `json:"keep_full"`
	KeepDays  int             `json:"keep_days"`
}

func (d *Daemon) listDatabases(w http.ResponseWriter, r *http.Request) {
	out := []databaseStatus{}
	for _, db := range d.cfg.Databases {
		st := databaseStatus{
			Name:     db.Name,
			Schedule: schedule{db.FullEvery, db.DiffEvery, db.IncrEvery, db.KeepFull, db.KeepDays},
			BusyJob:  d.jobs.Busy(db.Name),
		}
		if s := d.streamer(db.Name); s != nil {
			status := s.Status()
			st.Streaming = &status
		}
		backups, err := d.repo.ListBackups(r.Context(), db.Name)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		st.Backups = len(backups)
		if n := len(backups); n > 0 {
			b := backups[n-1]
			st.LastBackup = &restore.Step{BackupID: b.ID, Type: b.Type, StopTime: b.StopTime, Size: b.Size(), Stored: b.StoredSize()}
		}
		out = append(out, st)
	}
	writeJSON(w, http.StatusOK, out)
}

func (d *Daemon) listBackups(w http.ResponseWriter, r *http.Request, db *config.Database) {
	backups, err := d.repo.ListBackups(r.Context(), db.Name)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if backups == nil {
		backups = []repo.Backup{}
	}
	writeJSON(w, http.StatusOK, backups)
}

func (d *Daemon) createBackup(ctx context.Context, r *http.Request, db *config.Database) (Job, error) {
	var req struct {
		Type string `json:"type"`
	}
	if err := readJSON(r, &req); err != nil {
		return Job{}, err
	}
	if req.Type == "" {
		req.Type = "full"
	}
	typ, err := repo.ParseBackupType(req.Type)
	if err != nil {
		return Job{}, badRequest{err}
	}
	return d.startBackup(ctx, *db, typ, false, nil)
}

func (d *Daemon) restorePoints(w http.ResponseWriter, r *http.Request, db *config.Database) {
	win, err := restore.Points(r.Context(), d.repo, db.Name)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, win)
}

func (d *Daemon) markRestorePoint(w http.ResponseWriter, r *http.Request, db *config.Database) {
	var req struct {
		Name string `json:"name"`
	}
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	p, err := restore.Mark(r.Context(), d.repo, *db, req.Name)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, p)
}

// restoreRequest is the body of restore-plan and restore.
type restoreRequest struct {
	Time      string `json:"time"` // RFC 3339; empty = latest
	Name      string `json:"name"` // named restore point
	TargetDir string `json:"target_dir"`
	// TablespaceMapping moves tablespaces: old location → new directory.
	TablespaceMapping map[string]string `json:"tablespace_mapping"`
}

func (req restoreRequest) target() (restore.Target, error) {
	var t restore.Target
	if req.Time != "" && req.Name != "" {
		return t, badRequest{errors.New("use either time or name, not both")}
	}
	if req.Time != "" {
		parsed, err := time.Parse(time.RFC3339Nano, req.Time)
		if err != nil {
			return t, badRequest{fmt.Errorf("time must be RFC 3339, e.g. 2027-01-04T14:32:00Z")}
		}
		t.Time = parsed
	}
	t.Name = req.Name
	return t, nil
}

func (d *Daemon) restorePlan(w http.ResponseWriter, r *http.Request, db *config.Database) {
	var req restoreRequest
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	target, err := req.target()
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	plan, err := restore.MakePlan(r.Context(), d.repo, db.Name, target)
	if err != nil {
		// Almost always "outside the recovery window": the message explains.
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (d *Daemon) startRestore(ctx context.Context, r *http.Request, db *config.Database) (Job, error) {
	var req restoreRequest
	if err := readJSON(r, &req); err != nil {
		return Job{}, err
	}
	if req.TargetDir == "" {
		return Job{}, badRequest{errors.New("target_dir is required")}
	}
	if d.opts.Binary == "" || d.cfg.Path() == "" {
		return Job{}, errors.New("restore over the API needs the daemon started from a config file")
	}
	target, err := req.target()
	if err != nil {
		return Job{}, err
	}
	// Plan now so the caller gets errors like "too early" immediately.
	plan, err := restore.MakePlan(r.Context(), d.repo, db.Name, target)
	if err != nil {
		return Job{}, badRequest{err}
	}
	return d.jobs.Start(ctx, "restore", db.Name, true, func(ctx context.Context) (any, error) {
		opts := restore.Options{
			TargetDir:          req.TargetDir,
			RestoreCommand:     restore.RestoreCommand(d.opts.Binary, d.cfg.Path(), db.Name),
			RecoveryEndCommand: restore.RecoveryEndCommand(d.opts.Binary),
			TablespaceMapping:  req.TablespaceMapping,
			Log:                d.log,
		}
		if d.cfg.Postgres.BinDir != "" {
			opts.CombineBinary = filepath.Join(d.cfg.Postgres.BinDir, "pg_combinebackup")
		}
		if err := restore.Execute(ctx, d.repo, plan, opts); err != nil {
			return nil, err
		}
		result := map[string]any{
			"target_dir": req.TargetDir,
			"plan":       plan,
			"next_step":  fmt.Sprintf("pg_ctl -D %s -o \"-p 5440\" start", req.TargetDir),
		}
		if env := d.cfg.EnvSecrets(); len(env) > 0 {
			result["postgres_needs_env"] = env // names only
		}
		return result, nil
	})
}

func (d *Daemon) startVerify(ctx context.Context, r *http.Request, db *config.Database) (Job, error) {
	var req struct {
		Deep bool `json:"deep"`
	}
	if err := readJSON(r, &req); err != nil {
		return Job{}, err
	}
	return d.jobs.Start(ctx, "verify", db.Name, false, func(ctx context.Context) (any, error) {
		rep, err := verify.Run(ctx, d.repo, db.Name, req.Deep)
		if err != nil {
			return nil, err
		}
		if !rep.OK {
			return rep, errors.New("verification found problems")
		}
		return rep, nil
	})
}

// ---------------------------------------------------------------------------
// JSON helpers
// ---------------------------------------------------------------------------

// badRequest marks errors caused by the request itself (HTTP 400).
type badRequest struct{ error }

func (b badRequest) Unwrap() error { return b.error }

// readJSON decodes an optional JSON body (an empty body is fine).
func readJSON(r *http.Request, v any) error {
	if r.Body == nil || r.ContentLength == 0 {
		return nil
	}
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil && !errors.Is(err, io.EOF) {
		return badRequest{fmt.Errorf("invalid JSON body: %w", err)}
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
