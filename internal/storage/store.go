// Package storage hides where backup files physically live.
//
// Everything above this package (backups, WAL, restore) only talks to the
// Store interface, so adding a new place to keep backups (GCS, Azure, ...)
// means writing one new file here and nothing else.
//
// Objects are small enough to hold in memory: backups are split into chunks
// of a few tens of megabytes before they reach storage, and a WAL segment is
// 16 MB by default. That keeps this interface simple ([]byte in, []byte out).
package storage

import (
	"context"
	"errors"
)

// ErrNotFound is returned by Get when the key does not exist.
var ErrNotFound = errors.New("storage: object not found")

// Store is a flat key/value object store. Keys use "/" as a separator,
// for example "shop/wal/000000010000000000000003".
type Store interface {
	// Put writes data under key, replacing anything already there.
	// Implementations must make the write atomic: readers see either the old
	// object or the whole new one, never a half-written file.
	Put(ctx context.Context, key string, data []byte) error

	// Get returns the object stored under key, or ErrNotFound.
	Get(ctx context.Context, key string) ([]byte, error)

	// Exists reports whether key is present.
	Exists(ctx context.Context, key string) (bool, error)

	// List returns every key that starts with prefix, sorted.
	List(ctx context.Context, prefix string) ([]string, error)

	// Delete removes key. Deleting a missing key is not an error.
	Delete(ctx context.Context, key string) error
}

// ErrUnsupported means the store cannot do a conditional write.
var ErrUnsupported = errors.New("storage: conditional writes are not supported")

// Creator is a Store that can write a key only if it does not exist yet, as
// one atomic step. The repository lock is built on it.
type Creator interface {
	// Create writes data under key and returns true, or returns false and
	// leaves the object alone when the key already exists.
	Create(ctx context.Context, key string, data []byte) (bool, error)
}
