package doctor

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"

	"github.com/himanshusodha/pgbackupgo/internal/config"
	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

func TestSetupInstructions(t *testing.T) {
	db := config.Database{Name: "shop", URL: "postgres://backupper:pw@db.example.com:5432/postgres"}
	text := SetupInstructions(db, "203.0.113.10")
	for _, want := range []string{
		"CREATE ROLE backupper WITH LOGIN REPLICATION",
		"hostssl replication backupper 203.0.113.10/32 scram-sha-256",
		"db.example.com",
		"pgbackupgo doctor shop",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("instructions missing %q", want)
		}
	}
	if !strings.Contains(SetupInstructions(db, "2001:db8::1"), "2001:db8::1/128") {
		t.Error("IPv6 address should get /128")
	}
}

func TestCheckRepo(t *testing.T) {
	ctx := context.Background()
	store, _ := storage.NewLocal(t.TempDir())

	plain, _ := pipeline.NewCodec(nil)
	checks := CheckRepo(ctx, &repo.Repo{Store: store, Codec: plain})
	if !Passed(checks) || checks[1].Status != Warn {
		t.Fatalf("unencrypted repo: %+v", checks)
	}

	key := make([]byte, 32)
	rand.Read(key)
	enc, _ := pipeline.NewCodec(key)
	checks = CheckRepo(ctx, &repo.Repo{Store: store, Codec: enc})
	if !Passed(checks) || checks[1].Status != OK {
		t.Fatalf("encrypted repo: %+v", checks)
	}
	// The test object is cleaned up.
	if keys, _ := store.List(ctx, "doctor/"); len(keys) != 0 {
		t.Fatalf("left behind %v", keys)
	}
}

func TestCheckDatabaseUnreachable(t *testing.T) {
	db := config.Database{Name: "x", URL: "postgres://u@127.0.0.1:1/postgres?connect_timeout=1", Slot: "s"}
	checks := CheckDatabase(context.Background(), db)
	if Passed(checks) || checks[0].Fix == "" {
		t.Fatalf("unreachable server should fail with a fix: %+v", checks)
	}
}
