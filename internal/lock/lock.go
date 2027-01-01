// Package lock keeps two pgbackupgo processes from backing up or deleting the
// same database's backups at the same time.
//
// The lock lives in the repository, so it works across machines. Every time it
// is taken, a new numbered object is created ("…/000000000007.json") with a
// create-only-if-absent write: of two processes trying for the same number,
// exactly one wins. The holder renews its object while it works. An object
// that was not renewed for its TTL belongs to a process that died, and the
// next number may be taken. Machines sharing a repository need clocks that
// agree to well within the TTL (NTP).
package lock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

// DefaultTTL is how long a dead process can keep others waiting.
const DefaultTTL = 3 * time.Minute

var (
	// ErrHeld means somebody else holds the lock.
	ErrHeld = errors.New("the repository lock is held")
	// ErrLost is the context cause when a held lock could not be kept.
	ErrLost = errors.New("lost the repository lock")
)

// Record is what a lock object says about its holder.
type Record struct {
	ID         string    `json:"id"`
	Host       string    `json:"host"`
	PID        int       `json:"pid"`
	Purpose    string    `json:"purpose"`
	AcquiredAt time.Time `json:"acquired_at"`
	RenewedAt  time.Time `json:"renewed_at"`
	TTLSeconds int64     `json:"ttl_seconds"`
	Released   bool      `json:"released,omitempty"`
}

func (r Record) live(now time.Time) bool {
	return !r.Released && now.Sub(r.RenewedAt) < time.Duration(r.TTLSeconds)*time.Second
}

// HeldError says who holds the lock.
type HeldError struct{ Holder Record }

func (e *HeldError) Error() string {
	return fmt.Sprintf("another pgbackupgo is working on this database (%s, process %d on %s, last seen %s); "+
		"try again when it is done", e.Holder.Purpose, e.Holder.PID, e.Holder.Host,
		e.Holder.RenewedAt.UTC().Format(time.RFC3339))
}

// Is makes errors.Is(err, ErrHeld) work.
func (e *HeldError) Is(target error) bool { return target == ErrHeld }

// Options tunes a lock. Zero values get the defaults.
type Options struct {
	TTL    time.Duration
	Settle time.Duration // wait before confirming, on stores without conditional writes
}

// Lock is a held lock. Release it when the work is done.
type Lock struct {
	store  storage.Store
	prefix string
	seq    int64
	record Record
	cancel context.CancelCauseFunc
	done   chan struct{}
}

func key(prefix string, seq int64) string { return fmt.Sprintf("%s%012d.json", prefix, seq) }

// sequences returns the lock numbers present under prefix, and the highest.
func sequences(ctx context.Context, store storage.Store, prefix string) (all []int64, highest int64, err error) {
	keys, err := store.List(ctx, prefix)
	if err != nil {
		return nil, 0, err
	}
	for _, k := range keys {
		n, ok := strings.CutSuffix(strings.TrimPrefix(k, prefix), ".json")
		if !ok {
			continue
		}
		if seq, err := strconv.ParseInt(n, 10, 64); err == nil && seq > 0 {
			all = append(all, seq)
			highest = max(highest, seq)
		}
	}
	return all, highest, nil
}

// read loads a lock object; ok is false when it is gone or unreadable.
func read(ctx context.Context, store storage.Store, k string) (Record, bool, error) {
	data, err := store.Get(ctx, k)
	if errors.Is(err, storage.ErrNotFound) {
		return Record{}, false, nil
	}
	if err != nil {
		return Record{}, false, err
	}
	var r Record
	if json.Unmarshal(data, &r) != nil {
		return Record{}, false, nil // damaged: nobody can be renewing it
	}
	return r, true, nil
}

// Acquire takes the lock named by prefix. The returned context is cancelled if
// the lock is later lost; do the locked work under it. It returns a
// *HeldError when another process has the lock.
func Acquire(ctx context.Context, store storage.Store, prefix, purpose string, opts Options) (*Lock, context.Context, error) {
	if opts.TTL <= 0 {
		opts.TTL = DefaultTTL
	}
	if opts.Settle <= 0 {
		opts.Settle = 2 * time.Second
	}
	_, highest, err := sequences(ctx, store, prefix)
	if err != nil {
		return nil, nil, fmt.Errorf("read lock: %w", err)
	}
	if highest > 0 {
		holder, ok, err := read(ctx, store, key(prefix, highest))
		if err != nil {
			return nil, nil, fmt.Errorf("read lock: %w", err)
		}
		if ok && holder.live(time.Now()) {
			return nil, nil, &HeldError{holder}
		}
	}

	id := make([]byte, 12)
	if _, err := rand.Read(id); err != nil {
		return nil, nil, err
	}
	host, _ := os.Hostname()
	now := time.Now().UTC()
	l := &Lock{store: store, prefix: prefix, seq: highest + 1, done: make(chan struct{}), record: Record{
		ID: hex.EncodeToString(id), Host: host, PID: os.Getpid(), Purpose: purpose,
		AcquiredAt: now, RenewedAt: now, TTLSeconds: int64(max(opts.TTL, time.Second) / time.Second),
	}}
	if err := l.create(ctx, opts.Settle); err != nil {
		return nil, nil, err
	}

	lockCtx, cancel := context.WithCancelCause(ctx)
	l.cancel = cancel
	go l.heartbeat(lockCtx, opts.TTL)
	return l, lockCtx, nil
}

// create writes this lock's object and makes sure it really is ours.
func (l *Lock) create(ctx context.Context, settle time.Duration) error {
	k := key(l.prefix, l.seq)
	data, err := json.Marshal(l.record)
	if err != nil {
		return err
	}
	err = storage.ErrUnsupported
	if c, ok := l.store.(storage.Creator); ok {
		_, err = c.Create(ctx, k, data) // the read below tells who won
	}
	if errors.Is(err, storage.ErrUnsupported) {
		// Best effort: write if absent, wait, and see who wrote last.
		var exists bool
		if exists, err = l.store.Exists(ctx, k); err == nil && !exists {
			if err = l.store.Put(ctx, k, data); err == nil {
				select {
				case <-time.After(settle):
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
	}
	if err != nil {
		return fmt.Errorf("take lock: %w", err)
	}
	// Read back: a retried request can report "exists" for our own write.
	holder, ok, err := read(ctx, l.store, k)
	if err != nil {
		return fmt.Errorf("take lock: %w", err)
	}
	if !ok || holder.ID != l.record.ID {
		return &HeldError{holder}
	}
	// Somebody may have moved past this number while we were looking.
	_, highest, err := sequences(ctx, l.store, l.prefix)
	if err != nil {
		return fmt.Errorf("take lock: %w", err)
	}
	if highest > l.seq {
		newer, _, _ := read(ctx, l.store, key(l.prefix, highest))
		_ = l.store.Delete(ctx, k)
		return &HeldError{newer}
	}
	return nil
}

// heartbeat renews the lock until the context ends, and cancels it when the
// lock can no longer be trusted.
func (l *Lock) heartbeat(ctx context.Context, ttl time.Duration) {
	defer close(l.done)
	ticker := time.NewTicker(ttl / 4)
	defer ticker.Stop()
	renewed := time.Now()
	record := l.record
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		renewCtx, cancel := context.WithTimeout(ctx, ttl/4)
		_, highest, err := sequences(renewCtx, l.store, l.prefix)
		if err == nil && highest > l.seq {
			cancel()
			l.cancel(ErrLost)
			return
		}
		if err == nil {
			record.RenewedAt = time.Now().UTC()
			var data []byte
			if data, err = json.Marshal(record); err == nil {
				err = l.store.Put(renewCtx, key(l.prefix, l.seq), data)
			}
		}
		cancel()
		switch {
		case err == nil:
			renewed = time.Now()
		case time.Since(renewed) > ttl/2:
			l.cancel(ErrLost) // stop well before others may take over
			return
		}
	}
}

// Release gives the lock up. It works even after the caller's context was
// cancelled, so a normal shutdown never leaves the next start waiting.
func (l *Lock) Release() error {
	l.cancel(nil)
	<-l.done
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	record := l.record
	record.Released = true
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if err := l.store.Put(ctx, key(l.prefix, l.seq), data); err != nil {
		return fmt.Errorf("release lock: %w", err)
	}
	// Tidy older numbers. Best effort: leftovers are harmless.
	if all, _, err := sequences(ctx, l.store, l.prefix); err == nil {
		for _, seq := range all {
			if seq < l.seq {
				_ = l.store.Delete(ctx, key(l.prefix, seq))
			}
		}
	}
	return nil
}

// Prefix is where the backup/retention lock of a database lives.
func Prefix(db string) string { return db + "/lock/" }

// TestRestorePrefix is a separate lock, so test restores never block backups.
func TestRestorePrefix(db string) string { return db + "/test-restore-lock/" }
