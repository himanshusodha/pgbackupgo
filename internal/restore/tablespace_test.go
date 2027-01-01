package restore

import (
	"archive/tar"
	"bytes"
	"context"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

func TestTablespaceMapRoundTrip(t *testing.T) {
	spaces := []extractedSpace{
		{oid: "16384", location: "/a", dir: "/new/a b"},
		{oid: "16385", location: "/b", dir: "/new/line\nbreak\\slash"},
		{oid: "16386", dir: "/inside/data"}, // in place: not listed
	}
	got, err := parseTablespaceMap(formatTablespaceMap(spaces))
	want := map[string]string{"16384": "/new/a b", "16385": "/new/line\nbreak\\slash"}
	if err != nil || !maps.Equal(got, want) {
		t.Fatalf("got %q, %v", got, err)
	}
	for _, bad := range []string{"16384", "abc /x", "../1 /x", "1 \x00"} {
		if _, err := parseTablespaceMap(bad); err == nil {
			t.Errorf("parseTablespaceMap(%q) should fail", bad)
		}
	}
}

func FuzzParseTablespaceMap(f *testing.F) {
	f.Add("16384 /srv/space\n")
	f.Add("1 a\\\nb\r\n")
	f.Fuzz(func(t *testing.T, data string) {
		got, err := parseTablespaceMap(data)
		if err != nil {
			return
		}
		for oid, path := range got {
			if !oidRe.MatchString(oid) || path == "" {
				t.Fatalf("accepted %q %q", oid, path)
			}
		}
	})
}

func FuzzParseMapping(f *testing.F) {
	f.Add("/a=/b")
	f.Add(`/a\=1=/b`)
	f.Fuzz(func(t *testing.T, s string) {
		old, dest, err := ParseMapping(s)
		if err == nil && (!filepath.IsAbs(old) || !filepath.IsAbs(dest)) {
			t.Fatalf("accepted %q as %q=%q", s, old, dest)
		}
	})
}

// FuzzExtractTar asserts that no archive can write outside its directory.
func FuzzExtractTar(f *testing.F) {
	seed := func(entries ...tar.Header) {
		var buf bytes.Buffer
		w := tar.NewWriter(&buf)
		for _, h := range entries {
			w.WriteHeader(&h)
		}
		w.Close()
		f.Add(buf.Bytes())
	}
	seed(tar.Header{Name: "../x", Typeflag: tar.TypeReg})
	seed(tar.Header{Name: "pg_tblspc/1", Typeflag: tar.TypeSymlink, Linkname: "/"},
		tar.Header{Name: "pg_tblspc/1/x", Typeflag: tar.TypeReg})
	f.Fuzz(func(t *testing.T, data []byte) {
		parent := t.TempDir()
		dir := filepath.Join(parent, "data")
		os.Mkdir(dir, 0o700)
		_ = extractTar(bytes.NewReader(data), dir)
		entries, err := os.ReadDir(parent)
		if err != nil || len(entries) != 1 {
			t.Fatalf("wrote outside the directory: %v %v", entries, err)
		}
	})
}

func TestParseMapping(t *testing.T) {
	cases := []struct{ in, old, dest string }{
		{"/a=/b", "/a", "/b"},
		{`/a\=x=/b`, "/a=x", "/b"},
		{"/a", "", ""},
		{"a=/b", "", ""},
		{"/a=b", "", ""},
		{"/a=/b=/c", "", ""},
	}
	for _, c := range cases {
		old, dest, err := ParseMapping(c.in)
		if old != c.old || dest != c.dest || (err == nil) != (c.old != "") {
			t.Errorf("ParseMapping(%q) = %q %q %v", c.in, old, dest, err)
		}
	}
}

func TestTablespaceDestinations(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "data")
	full := filepath.Join(root, "full")
	os.MkdirAll(full, 0o700)
	os.WriteFile(filepath.Join(full, "x"), nil, 0o600)
	two := []repo.Tablespace{{OID: 1, Location: "/srv/one"}, {OID: 2, Location: "/srv/two"}}

	cases := []struct {
		name    string
		mapping map[string]string
		wantErr string
	}{
		{"defaults", nil, ""},
		{"mapped", map[string]string{"/srv/one": filepath.Join(root, "n1")}, ""},
		{"relative", map[string]string{"/srv/one": "n1"}, "absolute"},
		{"inside the data directory", map[string]string{"/srv/one": filepath.Join(target, "x")}, "outside"},
		{"contains the data directory", map[string]string{"/srv/one": root}, "outside"},
		{"shared", map[string]string{"/srv/one": root + "/s", "/srv/two": root + "/s/in"}, "share"},
		{"not empty", map[string]string{"/srv/one": full}, "not empty"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := newTablespaces(&Plan{Tablespaces: two}, Options{TargetDir: target, TablespaceMapping: c.mapping})
			if (err == nil) != (c.wantErr == "") || (err != nil && !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("err = %v, want %q", err, c.wantErr)
			}
		})
	}
}

func spaceTar(t *testing.T, files, links map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	for name, content := range files {
		w.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(content))})
		w.Write([]byte(content))
	}
	for name, to := range links {
		w.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeSymlink, Linkname: to})
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// A whole restore of a backup with a tablespace, without Postgres. The backup
// has no tablespace list, like one taken by an earlier version.
func TestExecuteWithTablespace(t *testing.T) {
	ctx := context.Background()
	store, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	codec, _ := pipeline.NewCodec(nil)
	r := &repo.Repo{Store: store, Codec: codec, ChunkSize: 1 << 20, Workers: 2}
	archive := func(name string, data []byte) repo.Archive {
		w := pipeline.NewChunkWriter(ctx, store, codec, r.ChunkSize, 2, func(i int) string {
			return repo.ChunkKey("shop", "b1", name, i)
		})
		w.Write(data)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return repo.Archive{Name: name, Chunks: w.Chunks()}
	}
	original := "/srv/original-space"
	b := repo.Backup{ID: "b1", Database: "shop", Type: repo.Full, Archives: []repo.Archive{
		archive("16384.tar", spaceTar(t, map[string]string{"PG_17/1/2": "table data"}, nil)),
		archive("base.tar", spaceTar(t,
			map[string]string{"tablespace_map": "16384 " + original + "\n16999 /srv/gone\n", "PG_VERSION": "17"},
			map[string]string{"pg_tblspc/16384": original})),
		archive("backup_manifest", []byte("{}")),
	}}
	plan := &Plan{Database: "shop", chain: []repo.Backup{b}}

	for name, mapped := range map[string]bool{"default place": false, "mapped": true} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			opts := Options{TargetDir: filepath.Join(root, "data"), RestoreCommand: "x"}
			want := filepath.Join(root, "data-tablespaces", "16384")
			if mapped {
				want = filepath.Join(root, "elsewhere")
				opts.TablespaceMapping = map[string]string{original: want}
			}
			if err := Execute(ctx, r, plan, opts); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(filepath.Join(opts.TargetDir, "pg_tblspc", "16384", "PG_17", "1", "2")); string(got) != "table data" {
				t.Fatalf("tablespace file: %q %v", got, err)
			}
			if link, _ := os.Readlink(filepath.Join(opts.TargetDir, "pg_tblspc", "16384")); link != want {
				t.Fatalf("link = %s, want %s", link, want)
			}
			// Nothing may still point at the original's directories.
			if m, _ := os.ReadFile(filepath.Join(opts.TargetDir, "tablespace_map")); string(m) != "16384 "+want+"\n" {
				t.Fatalf("tablespace_map = %q", m)
			}
		})
	}

	t.Run("typo in the mapping", func(t *testing.T) {
		dir := t.TempDir()
		err := Execute(ctx, r, plan, Options{TargetDir: filepath.Join(dir, "d"), RestoreCommand: "x",
			TablespaceMapping: map[string]string{"/srv/typo": filepath.Join(dir, "t")}})
		if err == nil || !strings.Contains(err.Error(), "no tablespace") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("never into a directory with files", func(t *testing.T) {
		full := t.TempDir()
		os.WriteFile(filepath.Join(full, "keep"), nil, 0o600)
		err := Execute(ctx, r, plan, Options{TargetDir: filepath.Join(t.TempDir(), "d"), RestoreCommand: "x",
			TablespaceMapping: map[string]string{original: full}})
		if err == nil || !strings.Contains(err.Error(), "not empty") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestRestoreSettingsCleanup(t *testing.T) {
	dir := t.TempDir()
	conf := filepath.Join(dir, "postgresql.auto.conf")
	original := "# Do not edit\nwork_mem = '8MB'\n"
	os.WriteFile(conf, []byte(original), 0o600)
	os.WriteFile(filepath.Join(dir, "standby.signal"), nil, 0o600)
	plan := &Plan{TargetName: "before"}

	// Twice: a backup of a restored copy must not collect blocks.
	for range 2 {
		if err := writeRecoveryConfig(dir, `"/bin/p" wal-fetch`, RecoveryEndCommand("/bin/p"), plan); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := os.ReadFile(conf)
	if strings.Count(string(got), "restore_command") != 1 ||
		!strings.Contains(string(got), `recovery_end_command = '"/bin/p" recovery-done .'`) {
		t.Fatalf("conf = %s", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "standby.signal")); !os.IsNotExist(err) {
		t.Fatal("standby.signal would keep the copy read-only")
	}
	if err := Cleanup(dir); err == nil {
		t.Fatal("cleanup must do nothing while recovery.signal is there")
	}
	os.Remove(filepath.Join(dir, "recovery.signal"))
	if err := Cleanup(dir); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(conf); string(got) != original {
		t.Fatalf("conf after cleanup = %q", got)
	}
}

func TestStripRestoreSettings(t *testing.T) {
	cases := map[string]struct{ in, want string }{
		"nothing": {"a = 1\n", "a = 1\n"},
		"block from an older version": {
			"a = 1\n\n# Added by pgbackupgo restore on x\nrestore_command = 'y'\nrecovery_target_action = 'promote'\nb = 2\n",
			"a = 1\nb = 2\n"},
		"end line": {"# Added by pgbackupgo restore on x\nrestore_command = 'y'\n# End of pgbackupgo restore settings\nb = 2\n", "b = 2\n"},
	}
	for name, c := range cases {
		if got := stripRestoreSettings(c.in); got != c.want {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}
