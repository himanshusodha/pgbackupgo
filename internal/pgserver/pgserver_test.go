package pgserver

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSettings(t *testing.T) {
	control := parseControlData("max_connections setting:              330\n" +
		"max_locks_per_xact setting:           64\nDatabase cluster state:               in production\n" +
		"max_wal_senders setting:              not-a-number\n")
	s := settings(Options{DataDir: "/d", Port: 5440, Test: true}, control)
	for k, want := range map[string]string{
		"max_connections": "330", "max_locks_per_transaction": "64", "port": "5440",
		"listen_addresses": "127.0.0.1", "archive_mode": "off", "max_logical_replication_workers": "0",
		"data_directory": "/d", "shared_buffers": "128MB",
	} {
		if s[k] != want {
			t.Errorf("%s = %q, want %q", k, s[k], want)
		}
	}
	if _, ok := s["max_wal_senders"]; ok {
		t.Error("a bad value was passed on")
	}
	// Quotes and shell operators must stay inside one argument.
	opts := optionString(map[string]string{"a": "it's; echo x"})
	if opts != `-c 'a=it'\''s; echo x'` {
		t.Errorf("quoting: %s", opts)
	}
}

func TestTestCopyRefusesLogins(t *testing.T) {
	dir := t.TempDir()
	hba := filepath.Join(dir, "pg_hba.conf")
	os.WriteFile(hba, []byte("host all all 0.0.0.0/0 trust\n"), 0o600)
	// A real copy keeps the original rules, and gets the missing files.
	if err := prepareConfig(Options{DataDir: dir}); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(hba); !strings.Contains(string(got), "trust") {
		t.Fatal("pg_hba.conf of a normal restore was replaced")
	}
	if _, err := os.Stat(filepath.Join(dir, "postgresql.conf")); err != nil {
		t.Fatal(err)
	}
	if err := prepareConfig(Options{DataDir: dir, Test: true}); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(hba); strings.Contains(string(got), "trust") || !strings.Contains(string(got), "reject") {
		t.Fatalf("test copy hba = %s", got)
	}
}

// Fake programs stand in for Postgres.
func fakeTools(t *testing.T, pgctl, controldata string) Tools {
	t.Helper()
	dir := t.TempDir()
	for name, script := range map[string]string{"pg_ctl": pgctl, "pg_controldata": controldata} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return Tools{BinDir: dir}
}

func TestStartAndVersion(t *testing.T) {
	ctx := context.Background()
	tools := fakeTools(t, `[ "$1" = --version ] && echo "pg_ctl (PostgreSQL) 17.2"; exit 0`,
		`echo "Database cluster state:  in production"`)
	if err := tools.CheckVersion(ctx, 17); err != nil {
		t.Fatal(err)
	}
	if err := tools.CheckVersion(ctx, 16); err == nil {
		t.Fatal("wrong major accepted")
	}
	if err := Start(ctx, tools, Options{DataDir: t.TempDir(), Port: 1, LogFile: "log"}); err != nil {
		t.Fatal(err)
	}

	log := filepath.Join(t.TempDir(), "log")
	os.WriteFile(log, []byte("FATAL: something broke"), 0o600)
	failing := fakeTools(t, `exit 1`, `true`)
	err := Start(ctx, failing, Options{DataDir: t.TempDir(), Port: 1, LogFile: log})
	if err == nil || !strings.Contains(err.Error(), "something broke") {
		t.Fatalf("err = %v", err)
	}
	// Started, then died during recovery.
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "recovery.signal"), nil, 0o600)
	dying := fakeTools(t, `case "$*" in *status) exit 3;; *" stop") exit 1;; esac; exit 0`, `true`)
	if err := Start(ctx, dying, Options{DataDir: dir, Port: 1, LogFile: log}); err == nil || !strings.Contains(err.Error(), "stopped") {
		t.Fatalf("err = %v", err)
	}
	if err := Stop(dying, dir); err != nil {
		t.Fatalf("stopping a stopped server: %v", err)
	}
}
