package config

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestSecretFiles(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "key"), []byte(key+"\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "access"), []byte("AK\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "secret"), []byte("SK\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "empty"), nil, 0o600)

	load := func(t *testing.T, repo string) (*Config, error) {
		t.Helper()
		p := filepath.Join(dir, "c.toml")
		os.WriteFile(p, []byte("[repo]\npath = \"/r\"\n"+repo), 0o600)
		return Load(p)
	}
	t.Setenv(EncryptionKeyEnv, "")

	// Relative paths start at the config file, not the working directory
	// (Postgres runs wal-fetch from the data directory).
	cfg, err := load(t, "encryption_key = \"${"+EncryptionKeyEnv+"}\"\nencryption_key_file = \"key\"\n"+
		"[repo.s3]\naccess_key_file = \"access\"\nsecret_key_file = \"secret\"\n")
	if err != nil {
		t.Fatal(err)
	}
	if k, _ := cfg.EncryptionKey(); len(k) != 32 || cfg.Repo.S3.AccessKey != "AK" || cfg.Repo.S3.SecretKey != "SK" {
		t.Fatal("secrets not read from files")
	}
	if len(cfg.UnsetEnv())+len(cfg.EnvSecrets()) != 0 {
		t.Fatalf("a secret with a file does not depend on the environment: %v %v", cfg.EnvSecrets(), cfg.UnsetEnv())
	}

	for name, repo := range map[string]string{
		"missing file": "encryption_key_file = \"nope\"\n",
		"empty file":   "encryption_key_file = \"empty\"\n",
	} {
		if _, err := load(t, repo); err == nil {
			t.Errorf("%s: must fail, not run unencrypted", name)
		}
	}
}

func TestEnvDependencies(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	cases := []struct {
		name        string
		env         map[string]string
		repo        string
		used, unset []string
	}{
		{"none", nil, "", nil, nil},
		{"key only in the environment", map[string]string{EncryptionKeyEnv: key}, "", []string{EncryptionKeyEnv}, nil},
		{"referenced and set", map[string]string{"AK": "a", "SK": "s"},
			"[repo.s3]\naccess_key = \"${AK}\"\nsecret_key = \"$SK\"\n", []string{"AK", "SK"}, nil},
		{"referenced and unset", nil, "encryption_key = \"${NOT_SET_HERE}\"\n", nil, []string{"NOT_SET_HERE"}},
		{"database password does not count", map[string]string{"PW": "p"},
			"[[database]]\nname = \"a\"\nurl = \"postgres://u:${PW}@h/db\"\n", nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(EncryptionKeyEnv, "")
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			cfg, err := Parse([]byte("[repo]\npath = \"/r\"\n" + c.repo))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(cfg.EnvSecrets(), c.used) || !slices.Equal(cfg.UnsetEnv(), c.unset) {
				t.Fatalf("used %v unset %v", cfg.EnvSecrets(), cfg.UnsetEnv())
			}
		})
	}
}

func TestNewSettings(t *testing.T) {
	cfg, err := Parse([]byte(minimal))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Alerts.WALWarnMB != 1024 || cfg.TestRestore.Every.Duration != 0 || cfg.Backup.MaxUploadKB != 0 {
		t.Fatalf("defaults: %+v %+v", cfg.Alerts, cfg.TestRestore)
	}
	for name, text := range map[string]string{
		"negative upload limit": "[backup]\nmax_upload_kb = -1\n",
		"negative keep_days":    "[[database]]\nname = \"a\"\nurl = \"x\"\nkeep_days = -1\n",
		"webhook scheme":        "[alerts]\nwebhook_url = \"file:///etc/passwd\"\n",
		"negative interval":     "[test_restore]\nevery = \"-1h\"\n",
	} {
		if _, err := Parse([]byte("[repo]\npath = \"/r\"\n" + text)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
