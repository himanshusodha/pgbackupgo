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
	Databases []Database `toml:"database"`

	path string // absolute path of the loaded file (restore needs it)
}

// Repo says where backups are stored and how they are encrypted.
type Repo struct {
	Type string `toml:"type"` // "local" or "s3"
	Path string `toml:"path"` // for type = "local"
	S3   S3     `toml:"s3"`   // for type = "s3"

	// EncryptionKey is 32 random bytes, base64 encoded (`pgbackupgo keygen`).
	// Empty means backups are compressed but not encrypted.
	EncryptionKey string `toml:"encryption_key"`
}

// S3 configures an S3-compatible bucket (AWS S3, Cloudflare R2, MinIO, ...).
type S3 struct {
	Endpoint  string `toml:"endpoint"`
	Bucket    string `toml:"bucket"`
	Prefix    string `toml:"prefix"`
	Region    string `toml:"region"`
	AccessKey string `toml:"access_key"`
	SecretKey string `toml:"secret_key"`
	Insecure  bool   `toml:"insecure"` // plain HTTP, only for local testing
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
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if cfg.path, err = filepath.Abs(path); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Parse reads config from TOML text, fills in defaults and validates it.
func Parse(data []byte) (*Config, error) {
	var cfg Config
	if _, err := toml.Decode(os.ExpandEnv(string(data)), &cfg); err != nil {
		return nil, err
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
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
