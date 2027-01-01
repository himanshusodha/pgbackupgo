package lock

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

const prefix = "shop/lock/"

func newStore(t *testing.T) *storage.Local {
	t.Helper()
	s, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// plain hides Create, like a store without conditional writes.
type plain struct{ storage.Store }

// unsupported has Create but the server refuses it.
type unsupported struct{ storage.Store }

func (unsupported) Create(context.Context, string, []byte) (bool, error) {
	return false, storage.ErrUnsupported
}

func TestExclusiveThenReleased(t *testing.T) {
	for name, store := range map[string]storage.Store{
		"conditional": newStore(t), "plain": plain{newStore(t)}, "unsupported": unsupported{newStore(t)},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			opts := Options{Settle: time.Millisecond}
			for round := range 3 {
				l, _, err := Acquire(ctx, store, prefix, "backup", opts)
				if err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
				_, _, err = Acquire(ctx, store, prefix, "retention", opts)
				var held *HeldError
				if !errors.Is(err, ErrHeld) || !errors.As(err, &held) || held.Holder.Purpose != "backup" {
					t.Fatalf("second acquire: %v", err)
				}
				if err := l.Release(); err != nil {
					t.Fatal(err)
				}
			}
			keys, _ := store.List(ctx, prefix)
			if len(keys) != 1 {
				t.Fatalf("old lock objects not tidied: %v", keys)
			}
		})
	}
}

func TestOnlyOneWinner(t *testing.T) {
	store := newStore(t)
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		winners []*Lock
	)
	for range 20 {
		wg.Go(func() {
			l, _, err := Acquire(context.Background(), store, prefix, "backup", Options{})
			if err != nil {
				if !errors.Is(err, ErrHeld) {
					t.Errorf("acquire: %v", err)
				}
				return
			}
			mu.Lock()
			winners = append(winners, l)
			mu.Unlock()
		})
	}
	wg.Wait()
	if len(winners) != 1 {
		t.Fatalf("%d processes hold the lock", len(winners))
	}
	if err := winners[0].Release(); err != nil {
		t.Fatal(err)
	}
}

// A process killed with -9 leaves its object behind; it must expire.
func TestDeadHolderExpires(t *testing.T) {
	cases := []struct {
		name string
		age  time.Duration
		data []byte
		held bool
	}{
		{name: "fresh", age: 10 * time.Second, held: true},
		{name: "expired", age: 4 * time.Minute},
		{name: "damaged", data: []byte("{not json")},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := newStore(t)
			data := c.data
			if data == nil {
				data, _ = json.Marshal(Record{ID: "dead", RenewedAt: time.Now().Add(-c.age), TTLSeconds: 180})
			}
			if err := store.Put(context.Background(), key(prefix, 7), data); err != nil {
				t.Fatal(err)
			}
			l, _, err := Acquire(context.Background(), store, prefix, "backup", Options{})
			if c.held != errors.Is(err, ErrHeld) {
				t.Fatalf("err = %v, want held=%v", err, c.held)
			}
			if err == nil {
				if l.seq != 8 {
					t.Errorf("seq = %d, want 8", l.seq)
				}
				l.Release()
			}
		})
	}
}

func TestLostLockCancelsTheWork(t *testing.T) {
	store := newStore(t)
	l, ctx, err := Acquire(context.Background(), store, prefix, "backup", Options{TTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release()
	// Somebody else moved on to the next number.
	if err := store.Put(context.Background(), key(prefix, l.seq+1), []byte("{}")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
		if !errors.Is(context.Cause(ctx), ErrLost) {
			t.Fatalf("cause = %v", context.Cause(ctx))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("work was not cancelled")
	}
}

func TestHeartbeatRenewsAndReleaseAfterCancel(t *testing.T) {
	store := newStore(t)
	parent, cancel := context.WithCancel(context.Background())
	l, _, err := Acquire(parent, store, prefix, "backup", Options{TTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	first := l.record.RenewedAt
	deadline := time.Now().Add(5 * time.Second)
	for {
		r, ok, err := read(context.Background(), store, key(prefix, l.seq))
		if err == nil && ok && r.RenewedAt.After(first) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never renewed")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Shutdown cancels the context first; the lock must still be given up.
	cancel()
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	again, _, err := Acquire(context.Background(), store, prefix, "backup", Options{})
	if err != nil {
		t.Fatalf("restart blocked: %v", err)
	}
	again.Release()
}
