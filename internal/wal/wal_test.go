package wal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

// Use tiny 16-byte "segments" so the tests can cross boundaries cheaply.
// The naming math still works because the split only depends on segSize.
const tinySeg = 16

func TestSegmentBufferFillsAndCompletes(t *testing.T) {
	b := newSegmentBuffer(1, 32, tinySeg) // segment number 2
	if b.segNo != 2 {
		t.Fatalf("segNo = %d", b.segNo)
	}

	// 10 bytes: segment not full yet.
	done, err := b.write(32, []byte("0123456789"))
	if err != nil || len(done) != 0 || b.end != 42 {
		t.Fatalf("first write: done=%d end=%d err=%v", len(done), b.end, err)
	}

	// 30 more bytes: completes segment 2 and 3, leaves 8 bytes in segment 4.
	done, err = b.write(42, []byte("abcdefghijklmnopqrstuvwxyz0123"))
	if err != nil {
		t.Fatal(err)
	}
	if len(done) != 2 {
		t.Fatalf("completed %d segments, want 2", len(done))
	}
	if string(done[0].Data) != "0123456789abcdef" || done[0].End != 48 {
		t.Fatalf("segment 2 = %q end %d", done[0].Data, done[0].End)
	}
	if string(done[1].Data) != "ghijklmnopqrstuv" || done[1].End != 64 {
		t.Fatalf("segment 3 = %q end %d", done[1].Data, done[1].End)
	}
	if done[0].Name == done[1].Name {
		t.Fatal("completed segments must have different names")
	}
	// The segment being filled is zero-padded after the data.
	if b.segNo != 4 || !bytes.Equal(b.data, append([]byte("wxyz0123"), make([]byte, 8)...)) {
		t.Fatalf("current segment %d = %q", b.segNo, b.data)
	}
}

func TestSegmentBufferRejectsGaps(t *testing.T) {
	b := newSegmentBuffer(1, 0, tinySeg)
	b.write(0, []byte("abc"))
	if _, err := b.write(10, []byte("x")); err == nil {
		t.Fatal("a gap in the stream must be an error")
	}
}

func TestSegmentBufferRealNames(t *testing.T) {
	b := newSegmentBuffer(1, 0x1000000, 16<<20)
	if b.name() != "000000010000000000000001" {
		t.Fatalf("name = %s", b.name())
	}
}

func newRepo(t *testing.T) *repo.Repo {
	store, _ := storage.NewLocal(t.TempDir())
	codec, _ := pipeline.NewCodec(nil)
	return &repo.Repo{Store: store, Codec: codec, ChunkSize: 1 << 20, Workers: 2}
}

func TestFetch(t *testing.T) {
	ctx := context.Background()
	r := newRepo(t)
	dir := t.TempDir()
	dest := filepath.Join(dir, "RECOVERYXLOG")

	r.PutWAL(ctx, "db", "000000010000000000000003", []byte("complete"))
	r.PutWAL(ctx, "db", "000000010000000000000004.partial", []byte("partial"))
	r.PutWAL(ctx, "db", "00000002.history", []byte("1\t0/5000000\tno recovery target specified\n"))

	// A complete segment.
	if err := Fetch(ctx, r, "db", "000000010000000000000003", dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); string(got) != "complete" {
		t.Fatalf("got %q", got)
	}
	// Only the partial exists: it is served under the normal name.
	if err := Fetch(ctx, r, "db", "000000010000000000000004", dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); string(got) != "partial" {
		t.Fatalf("got %q", got)
	}
	// History files.
	if err := Fetch(ctx, r, "db", "00000002.history", dest); err != nil {
		t.Fatal(err)
	}
	// Missing files and names we never store report ErrNotFound.
	for _, n := range []string{"000000010000000000000005", "00000003.history", "000000010000000000000003.00000028.backup"} {
		if err := Fetch(ctx, r, "db", n, dest); !errors.Is(err, ErrNotFound) {
			t.Errorf("Fetch(%s) = %v, want ErrNotFound", n, err)
		}
	}
	// No temp files left behind.
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("leftover files: %v", entries)
	}
}
