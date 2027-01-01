package storage

import (
	"bytes"
	"context"
	"io"
	"sync"
	"time"
)

// maxBurst is the most that is handed out in one read, so that a limit is
// smooth instead of sending whole chunks at line speed and then pausing.
const maxBurst = 64 << 10

// Limiter caps how fast bytes are uploaded. It is shared by every upload that
// carries it, so the cap is for the whole process, not per worker.
type Limiter struct {
	bytesPerSecond float64

	mu   sync.Mutex
	next time.Time // when the next bytes may be sent
}

// NewLimiter returns a limiter for kbPerSecond, or nil (no limit) for 0.
func NewLimiter(kbPerSecond int) *Limiter {
	if kbPerSecond <= 0 {
		return nil
	}
	return &Limiter{bytesPerSecond: float64(kbPerSecond) * 1024}
}

// reserve books n bytes and returns how long to wait before sending them.
func (l *Limiter) reserve(n int, now time.Time) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.next.Before(now) {
		l.next = now
	}
	wait := l.next.Sub(now)
	l.next = l.next.Add(time.Duration(float64(n) / l.bytesPerSecond * float64(time.Second)))
	return wait
}

type limiterKey struct{}

// WithLimiter makes uploads done with the returned context obey l.
func WithLimiter(ctx context.Context, l *Limiter) context.Context {
	if l == nil {
		return ctx
	}
	return context.WithValue(ctx, limiterKey{}, l)
}

// body is what an upload reads from.
type body interface {
	io.Reader
	io.ReaderAt
	io.Seeker
}

// throttle slows reads of r down to the limit carried by ctx, if any.
func throttle(ctx context.Context, r *bytes.Reader) body {
	l, _ := ctx.Value(limiterKey{}).(*Limiter)
	if l == nil {
		return r
	}
	return &throttled{ctx: ctx, limit: l, r: r}
}

type throttled struct {
	ctx   context.Context
	limit *Limiter
	r     *bytes.Reader
}

func (t *throttled) wait(n int) error {
	d := t.limit.reserve(n, time.Now())
	if d <= 0 {
		return t.ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-t.ctx.Done():
		return t.ctx.Err()
	}
}

func (t *throttled) Read(p []byte) (int, error) {
	n, err := t.r.Read(p[:min(len(p), maxBurst)])
	if n > 0 {
		if werr := t.wait(n); werr != nil {
			return 0, werr
		}
	}
	return n, err
}

// ReadAt must fill p (io.ReaderAt's contract), so it waits in steps.
func (t *throttled) ReadAt(p []byte, off int64) (int, error) {
	done := 0
	for done < len(p) {
		n, err := t.r.ReadAt(p[done:done+min(len(p)-done, maxBurst)], off+int64(done))
		if n > 0 {
			if werr := t.wait(n); werr != nil {
				return done, werr
			}
		}
		done += n
		if err != nil {
			return done, err
		}
	}
	return done, nil
}

func (t *throttled) Seek(offset int64, whence int) (int64, error) { return t.r.Seek(offset, whence) }
