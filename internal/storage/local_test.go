package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestLocalPutGetListDelete(t *testing.T) {
	ctx := context.Background()
	s, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Put and Get round-trip.
	if err := s.Put(ctx, "db/wal/seg1", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, "db/wal/seg1")
	if err != nil || string(got) != "hello" {
		t.Fatalf("Get = %q, %v", got, err)
	}

	// Overwrite replaces the content.
	if err := s.Put(ctx, "db/wal/seg1", []byte("again")); err != nil {
		t.Fatal(err)
	}
	got, _ = s.Get(ctx, "db/wal/seg1")
	if string(got) != "again" {
		t.Fatalf("overwrite: got %q", got)
	}

	// List only returns keys under the prefix, sorted.
	for _, k := range []string{"db/wal/seg3", "db/wal/seg2", "db/backups/b1/backup.json", "other/x"} {
		if err := s.Put(ctx, k, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	keys, err := s.List(ctx, "db/wal/")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"db/wal/seg1", "db/wal/seg2", "db/wal/seg3"}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("List = %v, want %v", keys, want)
	}

	// A prefix that is a partial file name works too.
	keys, _ = s.List(ctx, "db/wal/seg")
	if len(keys) != 3 {
		t.Fatalf("partial prefix: got %v", keys)
	}

	// Listing a prefix with nothing under it is fine.
	keys, err = s.List(ctx, "missing/")
	if err != nil || len(keys) != 0 {
		t.Fatalf("empty list = %v, %v", keys, err)
	}

	// Exists and Delete.
	if ok, _ := s.Exists(ctx, "db/wal/seg2"); !ok {
		t.Fatal("expected seg2 to exist")
	}
	if err := s.Delete(ctx, "db/wal/seg2"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.Exists(ctx, "db/wal/seg2"); ok {
		t.Fatal("seg2 still exists after delete")
	}
	if _, err := s.Get(ctx, "db/wal/seg2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get deleted = %v, want ErrNotFound", err)
	}
	// Deleting twice is not an error.
	if err := s.Delete(ctx, "db/wal/seg2"); err != nil {
		t.Fatal(err)
	}
}

func TestLocalRejectsEscapingKeys(t *testing.T) {
	s, _ := NewLocal(t.TempDir())
	for _, k := range []string{"", "/abs", "../up", "a/../../b"} {
		if err := s.Put(context.Background(), k, nil); err == nil {
			t.Errorf("Put(%q) should fail", k)
		}
	}
}

func TestLocalListSkipsTempFiles(t *testing.T) {
	dir := t.TempDir()
	s, _ := NewLocal(dir)
	// Simulate a crash in the middle of a Put.
	os.MkdirAll(filepath.Join(dir, "db"), 0o700)
	os.WriteFile(filepath.Join(dir, "db", "x"+tmpMarker+"123"), []byte("partial"), 0o600)

	keys, err := s.List(context.Background(), "db/")
	if err != nil || len(keys) != 0 {
		t.Fatalf("List = %v, %v; temp files must be hidden", keys, err)
	}
}

func TestLocalDeleteRemovesEmptyDirs(t *testing.T) {
	dir := t.TempDir()
	s, _ := NewLocal(dir)
	ctx := context.Background()
	s.Put(ctx, "db/backups/b1/chunk", []byte("x"))
	s.Delete(ctx, "db/backups/b1/chunk")
	if _, err := os.Stat(filepath.Join(dir, "db")); !os.IsNotExist(err) {
		t.Fatalf("empty directories should be removed, stat err = %v", err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("root must stay: %v", err)
	}
}
