package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Postgres reads an exit status of 1-125 from restore_command as "no more
// WAL" and opens the database. Anything broken must exit above that.
func TestWALFetchExitStatus(t *testing.T) {
	dir := t.TempDir()
	config := func(name, text string) string {
		p := filepath.Join(dir, name)
		os.WriteFile(p, []byte(text), 0o600)
		return p
	}
	good := config("good.toml", "[repo]\npath = \""+filepath.Join(dir, "repo")+"\"\n")
	badKeyFile := config("key.toml", "[repo]\npath = \"/r\"\nencryption_key_file = \"nope\"\n")
	os.MkdirAll(filepath.Join(dir, "repo", "shop", "wal"), 0o700)
	os.WriteFile(filepath.Join(dir, "repo", "shop", "wal", "000000010000000000000002"), []byte("garbage"), 0o600)
	dest := filepath.Join(dir, "out")

	cases := []struct {
		name   string
		config string
		args   []string
		code   int
	}{
		{"not stored", good, []string{"shop", "000000010000000000000001", dest}, 1},
		{"unreadable object", good, []string{"shop", "000000010000000000000002", dest}, walFetchBroken},
		{"missing config", filepath.Join(dir, "none"), []string{"shop", "x", dest}, walFetchBroken},
		{"missing key file", badKeyFile, []string{"shop", "x", dest}, walFetchBroken},
		{"bad usage", good, nil, walFetchBroken},
	}
	for _, c := range cases {
		var exit exitError
		if err := cmdWALFetch(c.config, c.args); !errors.As(err, &exit) || exit.code != c.code {
			t.Errorf("%s: %v, want exit %d", c.name, err, c.code)
		}
	}
}

func TestConfirm(t *testing.T) {
	for in, want := range map[string]bool{"slot1\n": true, "y\n": false, "\n": false, "": false} {
		if got := confirm(strings.NewReader(in), io.Discard, "slot1"); got != want {
			t.Errorf("confirm(%q) = %v", in, got)
		}
	}
}
