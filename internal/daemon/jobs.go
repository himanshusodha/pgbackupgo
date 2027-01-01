package daemon

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

// ErrBusy means another backup or restore is already running for the database.
var ErrBusy = errors.New("another backup or restore is already running for this database")

// keepJobs is how many finished jobs are remembered for the API.
const keepJobs = 200

// Job is a piece of background work started by the scheduler or the API.
type Job struct {
	ID         string     `json:"id"`
	Kind       string     `json:"kind"` // backup, restore, verify, retention
	Database   string     `json:"database"`
	State      string     `json:"state"` // running, succeeded, failed
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Error      string     `json:"error,omitempty"`
	Result     any        `json:"result,omitempty"`
}

// Jobs runs background jobs and remembers recent ones. Jobs live in memory:
// after a restart, the repository itself still shows every backup.
type Jobs struct {
	mu    sync.Mutex
	jobs  map[string]*Job
	order []string          // job IDs, oldest first
	busy  map[string]string // database → running exclusive job ID
	wg    sync.WaitGroup
}

// NewJobs creates an empty registry.
func NewJobs() *Jobs {
	return &Jobs{jobs: map[string]*Job{}, busy: map[string]string{}}
}

// Start runs fn in the background. An exclusive job (backup, restore)
// refuses to start while another exclusive job runs for the same database.
func (j *Jobs) Start(ctx context.Context, kind, db string, exclusive bool, fn func(context.Context) (any, error)) (Job, error) {
	j.mu.Lock()
	if exclusive {
		if _, running := j.busy[db]; running {
			j.mu.Unlock()
			return Job{}, ErrBusy
		}
	}
	job := &Job{ID: newID(), Kind: kind, Database: db, State: "running", StartedAt: time.Now().UTC()}
	j.jobs[job.ID] = job
	j.order = append(j.order, job.ID)
	if exclusive {
		j.busy[db] = job.ID
	}
	j.forgetOld()
	snapshot := *job
	j.mu.Unlock()

	j.wg.Go(func() {
		result, err := fn(ctx)
		j.mu.Lock()
		defer j.mu.Unlock()
		now := time.Now().UTC()
		job.FinishedAt = &now
		job.Result = result
		job.State = "succeeded"
		if err != nil {
			job.State, job.Error = "failed", err.Error()
		}
		if exclusive {
			delete(j.busy, db)
		}
	})
	return snapshot, nil
}

// Busy reports whether an exclusive job is running for db.
func (j *Jobs) Busy(db string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	_, ok := j.busy[db]
	return ok
}

// Get returns a copy of one job.
func (j *Jobs) Get(id string) (Job, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	job, ok := j.jobs[id]
	if !ok {
		return Job{}, false
	}
	return *job, true
}

// List returns copies of all remembered jobs, newest first.
func (j *Jobs) List() []Job {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]Job, 0, len(j.order))
	for i := len(j.order) - 1; i >= 0; i-- {
		out = append(out, *j.jobs[j.order[i]])
	}
	return out
}

// Wait blocks until every running job has finished.
func (j *Jobs) Wait() { j.wg.Wait() }

// forgetOld drops the oldest finished jobs beyond keepJobs. Caller holds mu.
func (j *Jobs) forgetOld() {
	for len(j.order) > keepJobs {
		oldest := j.jobs[j.order[0]]
		if oldest.State == "running" {
			return
		}
		delete(j.jobs, j.order[0])
		j.order = j.order[1:]
	}
}

func newID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}
