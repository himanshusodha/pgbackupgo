package config

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const minimal = `
[repo]
path = "/tmp/repo"

[[database]]
name = "shop-eu"
url  = "postgres://u:p@localhost/postgres"
`

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Repo.Type != "local" {
		t.Errorf("repo type = %q, want local", cfg.Repo.Type)
	}
	if cfg.Backup.ChunkSizeMB != 32 || cfg.Backup.Workers != 4 || !*cfg.Backup.FastCheckpoint {
		t.Errorf("backup defaults wrong: %+v", cfg.Backup)
	}
	if cfg.API.Listen != "127.0.0.1:7480" {
		t.Errorf("api listen = %q", cfg.API.Listen)
	}
	db := cfg.Databases[0]
	if db.Slot != "pgbackupgo_shop_eu" {
		t.Errorf("slot = %q, want pgbackupgo_shop_eu", db.Slot)
	}
	if db.PartialFlush.Duration != 10*time.Second {
		t.Errorf("partial flush = %v", db.PartialFlush)
	}
}

func TestParseFullConfig(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	t.Setenv("DB_PASSWORD", "s3cret")
	cfg, err := Parse([]byte(`
[repo]
type = "s3"
encryption_key = "` + key + `"
[repo.s3]
endpoint = "acc.r2.cloudflarestorage.com"
bucket = "backups"
region = "auto"

[backup]
chunk_size_mb = 64
workers = 8
fast_checkpoint = false

[api]
listen = ":9000"
token = "t"

[[database]]
name = "shop"
url = "postgres://pgbackup:${DB_PASSWORD}@db/postgres"
full_every = "168h"
diff_every = "24h"
incr_every = "6h"
keep_full = 2
partial_flush = "5s"
`))
	if err != nil {
		t.Fatal(err)
	}
	db, err := cfg.Database("shop")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(db.URL, "s3cret") {
		t.Errorf("env var not expanded: %s", db.URL)
	}
	if db.FullEvery.Duration != 168*time.Hour || db.IncrEvery.Duration != 6*time.Hour || db.KeepFull != 2 {
		t.Errorf("schedule parsed wrong: %+v", db)
	}
	if *cfg.Backup.FastCheckpoint {
		t.Error("fast_checkpoint = false was ignored")
	}
	k, err := cfg.EncryptionKey()
	if err != nil || len(k) != 32 {
		t.Errorf("key = %v, %v", k, err)
	}
}

func TestValidationErrors(t *testing.T) {
	cases := map[string]string{
		"missing path":    `[repo]` + "\n",
		"bad type":        "[repo]\ntype = \"ftp\"\n",
		"s3 no bucket":    "[repo]\ntype = \"s3\"\n[repo.s3]\nendpoint = \"x\"\n",
		"bad name":        "[repo]\npath = \"/r\"\n[[database]]\nname = \"Shop DB\"\nurl = \"x\"\n",
		"missing url":     "[repo]\npath = \"/r\"\n[[database]]\nname = \"shop\"\n",
		"duplicate":       "[repo]\npath = \"/r\"\n[[database]]\nname = \"a\"\nurl = \"x\"\n[[database]]\nname = \"a\"\nurl = \"y\"\n",
		"bad slot":        "[repo]\npath = \"/r\"\n[[database]]\nname = \"a\"\nurl = \"x\"\nslot = \"Bad-Slot\"\n",
		"bad key":         "[repo]\npath = \"/r\"\nencryption_key = \"abc\"\n",
		"bad duration":    "[repo]\npath = \"/r\"\n[[database]]\nname = \"a\"\nurl = \"x\"\nfull_every = \"weekly\"\n",
		"negative keep":   "[repo]\npath = \"/r\"\n[[database]]\nname = \"a\"\nurl = \"x\"\nkeep_full = -1\n",
		"not toml at all": "this is not toml",
	}
	for name, text := range cases {
		if _, err := Parse([]byte(text)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestEncryptionKeyFromEnv(t *testing.T) {
	t.Setenv(EncryptionKeyEnv, base64.StdEncoding.EncodeToString(make([]byte, 32)))
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if k, _ := cfg.EncryptionKey(); len(k) != 32 {
		t.Fatal("key from environment not used")
	}
}

func TestLoadRecordsAbsolutePath(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "pgbackupgo.toml")
	os.WriteFile(p, []byte(minimal), 0o600)
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(cfg.Path()) {
		t.Fatalf("Path() = %q, want absolute", cfg.Path())
	}
	if _, err := cfg.Database("nope"); err == nil {
		t.Fatal("unknown database should be an error")
	}
}

// The example config shipped in the repository must always load.
func TestExampleConfigLoads(t *testing.T) {
	t.Setenv("PGBACKUPGO_ENCRYPTION_KEY", "")
	cfg, err := Load("../../pgbackupgo.example.toml")
	if err != nil {
		t.Fatal(err)
	}
	db, err := cfg.Database("shop")
	if err != nil || db.KeepFull != 4 || db.Slot != "pgbackupgo_shop" || db.FullEvery.Hours() != 168 {
		t.Fatalf("example database = %+v, %v", db, err)
	}
}
