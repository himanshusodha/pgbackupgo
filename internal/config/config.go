// Package config loads pgbackupgo's TOML configuration file.
//
// A minimal config looks like this (see examples in docs/):
//
//	[repo]
//	type = "local"
//	path = "/var/lib/pgbackupgo"
//
//	[[database]]
//	name = "shop"
//	url  = "postgres://pgbackup:${PGBACKUP_PASSWORD}@db.example.com:5432/postgres"
//
// ${VAR} references are replaced with environment variables, so secrets can
// stay out of the file.
package config

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

// EncryptionKeyEnv can hold the encryption key instead of the config file.
const EncryptionKeyEnv = "PGBACKUPGO_ENCRYPTION_KEY"

// Config is the whole configuration file.
type Config struct {
	Repo      Repo       `toml:"repo"`
	Backup    Backup     `toml:"backup"`
	API       API        `toml:"api"`
	Alerts    Alerts     `toml:"alerts"`
	Postgres  Postgres   `toml:"postgres"`
	Databases []Database `toml:"database"`

	TestRestore TestRestore `toml:"test_restore"`

	path     string   // absolute path of the loaded file (restore needs it)
	envRepo  []string // environment variables the [repo] section depends on
	envUnset []string // those of them that are not set
}

// Alerts says when and where `pgbackupgo run` raises an alarm.
type Alerts struct {
	// WebhookURL receives a JSON POST (Slack incoming webhooks work) for
	// failed backups, failed test restores and WAL piling up on the server.
	WebhookURL string `toml:"webhook_url"`
	// WALWarnMB warns when the replication slot holds more WAL than this
	// (default 1024, -1 turns the warning off).
	WALWarnMB int `toml:"wal_warn_mb"`
}

// Postgres says where the local Postgres programs are (pg_ctl,
// pg_controldata, pg_combinebackup). Empty means "look on PATH".
type Postgres struct {
	BinDir string `toml:"bin_dir"`
}

// TestRestore makes `pgbackupgo run` restore the newest backup now and then,
// start it, and report whether that worked.
type TestRestore struct {
	Every   Duration `toml:"every"`   // 0 (default) = off
	Dir     string   `toml:"dir"`     // where the temporary copy goes (default: system temp)
	Timeout Duration `toml:"timeout"` // give up after this long (default 6h)
}

// Repo says where backups are stored and how they are encrypted.
type Repo struct {
	Type string `toml:"type"` // "local" or "s3"
	Path string `toml:"path"` // for type = "local"
	S3   S3     `toml:"s3"`   // for type = "s3"

	// EncryptionKey is 32 random bytes, base64 encoded (`pgbackupgo keygen`).
	// Empty means backups are compressed but not encrypted.
	EncryptionKey string `toml:"encryption_key"`
	// EncryptionKeyFile holds the same key in a file, used when
	// encryption_key is empty. Postgres can read it during a restore, which
	// it cannot do for a key that only lives in pgbackupgo's environment.
	EncryptionKeyFile string `toml:"encryption_key_file"`
}

// S3 configures an S3-compatible bucket (AWS S3, Cloudflare R2, MinIO, ...).
type S3 struct {
	Endpoint  string `toml:"endpoint"`
	Bucket    string `toml:"bucket"`
	Prefix    string `toml:"prefix"`
	Region    string `toml:"region"`
	AccessKey string `toml:"access_key"`
	SecretKey string `toml:"secret_key"`
	// AccessKeyFile and SecretKeyFile are used when the values above are empty.
	AccessKeyFile string `toml:"access_key_file"`
	SecretKeyFile string `toml:"secret_key_file"`
	Insecure      bool   `toml:"insecure"` // plain HTTP, only for local testing
}

// Backup holds tuning knobs shared by all databases.
type Backup struct {
	ChunkSizeMB int `toml:"chunk_size_mb"` // size of each stored piece (default 32)
	Workers     int `toml:"workers"`       // parallel uploads/downloads (default 4)

	// FastCheckpoint starts a backup immediately by forcing a checkpoint.
	// Set to false on busy servers to spread the checkpoint I/O instead
	// (the backup then waits for the next scheduled checkpoint).
	FastCheckpoint *bool `toml:"fast_checkpoint"`

	// MaxRateKB limits how fast Postgres sends backup data, in kB/s (0 = no limit).
	MaxRateKB int32 `toml:"max_rate_kb"`

	// MaxUploadKB limits how fast backup data is uploaded, in kB/s (0 = no
	// limit). WAL is never throttled: it must keep up with the server.
	MaxUploadKB int `toml:"max_upload_kb"`
}

// API configures the HTTP API served by `pgbackupgo run`.
type API struct {
	Listen string `toml:"listen"` // default "127.0.0.1:7480"
	Token  string `toml:"token"`  // if set, requests need "Authorization: Bearer <token>"
}

// Database is one Postgres server to back up.
type Database struct {
	Name string `toml:"name"` // short name used in the repository and commands
	URL  string `toml:"url"`  // connection URL of a role with REPLICATION
	Slot string `toml:"slot"` // replication slot name (default "pgbackupgo_<name>")

	// Schedule used by `pgbackupgo run`. Zero disables that backup type.
	FullEvery Duration `toml:"full_every"` // e.g. "168h" (weekly)
	DiffEvery Duration `toml:"diff_every"` // e.g. "24h"  (daily, PG 17+)
	IncrEvery Duration `toml:"incr_every"` // e.g. "6h"   (PG 17+)

	// KeepFull is how many full backups (with their diffs/incrs and WAL) to
	// keep. 0 keeps everything.
	KeepFull int `toml:"keep_full"`

	// KeepDays keeps whatever is needed to restore to any moment in the last
	// N days. With keep_full too, a backup is kept if either rule wants it.
	KeepDays int `toml:"keep_days"`

	// PartialFlush is how often the WAL segment being written is uploaded
	// even if it isn't full. It bounds how much data can be lost if the
	// database server disappears. Default 10s.
	PartialFlush Duration `toml:"partial_flush"`
}

// Duration lets the TOML file say "24h" or "90s".
type Duration struct{ time.Duration }

// UnmarshalText parses values like "24h".
func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(string(b))
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

// MarshalText writes the duration back as text (used by the HTTP API).
func (d Duration) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// Load reads and validates the config file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	cfg, err := parse(data, filepath.Dir(abs))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	cfg.path = abs
	return cfg, nil
}

// Parse reads config from TOML text, fills in defaults and validates it.
func Parse(data []byte) (*Config, error) { return parse(data, "") }

// parse is Parse with the directory that relative *_file paths start from.
func parse(data []byte, dir string) (*Config, error) {
	var cfg Config
	if _, err := toml.Decode(os.ExpandEnv(string(data)), &cfg); err != nil {
		return nil, err
	}
	cfg.findEnvDependencies(string(data))
	if err := cfg.readSecretFiles(dir); err != nil {
		return nil, err
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// findEnvDependencies notes which environment variables the [repo] section
// uses. Postgres runs `wal-fetch` without pgbackupgo's environment, so a
// restore has to know about them.
func (c *Config) findEnvDependencies(text string) {
	const mark = "__pgbackupgo_env__"
	var probe struct {
		Repo Repo `toml:"repo"`
	}
	marked := os.Expand(text, func(name string) string { return mark + name + mark })
	if _, err := toml.Decode(marked, &probe); err != nil {
		return // e.g. a variable used for a number; nothing to report
	}
	r := probe.Repo
	need := map[string]bool{}
	for _, v := range []string{r.Path, r.EncryptionKey, r.EncryptionKeyFile, r.S3.Endpoint, r.S3.Bucket, r.S3.Prefix,
		r.S3.Region, r.S3.AccessKey, r.S3.SecretKey, r.S3.AccessKeyFile, r.S3.SecretKeyFile} {
		parts := strings.Split(v, mark)
		for i := 1; i < len(parts); i += 2 {
			need[parts[i]] = true
		}
	}
	// A value that has a file to fall back on does not depend on the variable.
	onlyVar := func(v string) (string, bool) {
		parts := strings.Split(v, mark)
		if len(parts) == 3 && parts[0] == "" && parts[2] == "" {
			return parts[1], true
		}
		return "", false
	}
	for _, p := range [][2]string{{r.EncryptionKey, r.EncryptionKeyFile},
		{r.S3.AccessKey, r.S3.AccessKeyFile}, {r.S3.SecretKey, r.S3.SecretKeyFile}} {
		if name, ok := onlyVar(p[0]); ok && p[1] != "" {
			delete(need, name)
		}
	}
	// The key may come from the environment without being mentioned at all.
	if r.EncryptionKey == "" && r.EncryptionKeyFile == "" && os.Getenv(EncryptionKeyEnv) != "" {
		need[EncryptionKeyEnv] = true
	}
	c.envRepo, c.envUnset = nil, nil
	for name := range need {
		if os.Getenv(name) == "" {
			c.envUnset = append(c.envUnset, name)
		} else {
			c.envRepo = append(c.envRepo, name)
		}
	}
	sort.Strings(c.envRepo)
	sort.Strings(c.envUnset)
}

// EnvSecrets names the environment variables this process uses to reach the
// repository. Whatever runs `wal-fetch` (Postgres, during a restore) needs them
// too.
func (c *Config) EnvSecrets() []string { return c.envRepo }

// UnsetEnv names the variables the [repo] section mentions that are not set.
// That is normal for an unencrypted repository, so it is only a hint.
func (c *Config) UnsetEnv() []string { return c.envUnset }

// readSecretFiles fills empty secrets from their *_file settings.
func (c *Config) readSecretFiles(dir string) error {
	for _, s := range []struct {
		name  string
		value *string
		file  *string
	}{
		{"repo.encryption_key_file", &c.Repo.EncryptionKey, &c.Repo.EncryptionKeyFile},
		{"repo.s3.access_key_file", &c.Repo.S3.AccessKey, &c.Repo.S3.AccessKeyFile},
		{"repo.s3.secret_key_file", &c.Repo.S3.SecretKey, &c.Repo.S3.SecretKeyFile},
	} {
		if *s.file == "" {
			continue
		}
		if !filepath.IsAbs(*s.file) {
			*s.file = filepath.Join(dir, *s.file)
		}
		if *s.value != "" {
			continue // the value in the config (or its variable) wins
		}
		data, err := os.ReadFile(*s.file)
		if err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		if *s.value = strings.TrimSpace(string(data)); *s.value == "" {
			return fmt.Errorf("%s: %s is empty", s.name, *s.file)
		}
	}
	return nil
}

// Path is the absolute path of the loaded config file ("" if parsed from text).
func (c *Config) Path() string { return c.path }

func (c *Config) applyDefaults() {
	if c.Repo.Type == "" {
		c.Repo.Type = "local"
	}
	if c.Backup.ChunkSizeMB <= 0 {
		c.Backup.ChunkSizeMB = 32
	}
	if c.Backup.Workers <= 0 {
		c.Backup.Workers = 4
	}
	if c.Backup.FastCheckpoint == nil {
		yes := true
		c.Backup.FastCheckpoint = &yes
	}
	if c.Alerts.WALWarnMB == 0 {
		c.Alerts.WALWarnMB = 1024
	}
	if c.TestRestore.Timeout.Duration <= 0 {
		c.TestRestore.Timeout.Duration = 6 * time.Hour
	}
	if c.API.Listen == "" {
		c.API.Listen = "127.0.0.1:7480"
	}
	for i := range c.Databases {
		db := &c.Databases[i]
		if db.Slot == "" {
			// Slot names may only contain lowercase letters, digits and "_".
			db.Slot = "pgbackupgo_" + strings.ReplaceAll(db.Name, "-", "_")
		}
		if db.PartialFlush.Duration <= 0 {
			db.PartialFlush.Duration = 10 * time.Second
		}
	}
}

var (
	nameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	slotRe = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)
)

func (c *Config) validate() error {
	switch c.Repo.Type {
	case "local":
		if c.Repo.Path == "" {
			return fmt.Errorf("repo.path is required for a local repository")
		}
	case "s3":
		if c.Repo.S3.Endpoint == "" || c.Repo.S3.Bucket == "" {
			return fmt.Errorf("repo.s3.endpoint and repo.s3.bucket are required")
		}
	default:
		return fmt.Errorf("repo.type must be \"local\" or \"s3\", got %q", c.Repo.Type)
	}
	if _, err := c.EncryptionKey(); err != nil {
		return err
	}

	if c.Backup.MaxUploadKB < 0 {
		return fmt.Errorf("backup.max_upload_kb cannot be negative")
	}
	if u := c.Alerts.WebhookURL; u != "" && !strings.HasPrefix(u, "https://") && !strings.HasPrefix(u, "http://") {
		return fmt.Errorf("alerts.webhook_url must start with https:// or http://") // never echo it: it is a secret
	}
	if c.TestRestore.Every.Duration < 0 {
		return fmt.Errorf("test_restore.every cannot be negative")
	}

	seen := map[string]bool{}
	for _, db := range c.Databases {
		if !nameRe.MatchString(db.Name) {
			return fmt.Errorf("database name %q: use lowercase letters, digits, '-' or '_'", db.Name)
		}
		if seen[db.Name] {
			return fmt.Errorf("database %q is defined twice", db.Name)
		}
		seen[db.Name] = true
		if db.URL == "" {
			return fmt.Errorf("database %q: url is required", db.Name)
		}
		if !slotRe.MatchString(db.Slot) {
			return fmt.Errorf("database %q: slot %q may only use lowercase letters, digits and '_'", db.Name, db.Slot)
		}
		if db.KeepFull < 0 {
			return fmt.Errorf("database %q: keep_full cannot be negative", db.Name)
		}
		if db.KeepDays < 0 {
			return fmt.Errorf("database %q: keep_days cannot be negative", db.Name)
		}
	}
	return nil
}

// EncryptionKey returns the 32-byte key, or nil when encryption is off.
// The config file wins over the PGBACKUPGO_ENCRYPTION_KEY environment variable.
func (c *Config) EncryptionKey() ([]byte, error) {
	encoded := c.Repo.EncryptionKey
	if encoded == "" {
		encoded = os.Getenv(EncryptionKeyEnv)
	}
	if encoded == "" {
		return nil, nil
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil || len(key) != 32 {
		return nil, fmt.Errorf("encryption key must be 32 bytes, base64 encoded (generate one with `pgbackupgo keygen`)")
	}
	return key, nil
}

// Database returns the database with the given name.
func (c *Config) Database(name string) (*Database, error) {
	for i := range c.Databases {
		if c.Databases[i].Name == name {
			return &c.Databases[i], nil
		}
	}
	return nil, fmt.Errorf("no database named %q in the config", name)
}
