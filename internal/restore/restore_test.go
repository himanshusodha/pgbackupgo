package restore

import (
	"archive/tar"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

var t0 = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func at(h int) time.Time { return t0.Add(time.Duration(h) * time.Hour) }

func newRepo(t *testing.T) *repo.Repo {
	store, _ := storage.NewLocal(t.TempDir())
	codec, _ := pipeline.NewCodec(nil)
	return &repo.Repo{Store: store, Codec: codec, ChunkSize: 1 << 20, Workers: 2}
}

// saveBackups stores manifests for a week-like chain: full, diff, incr, full.
func saveBackups(t *testing.T, r *repo.Repo) {
	ctx := context.Background()
	for _, b := range []repo.Backup{
		{ID: "1F", Type: repo.Full, StopTime: at(1), PGVersion: 170000},
		{ID: "2D", Type: repo.Differential, Parent: "1F", StopTime: at(5), PGVersion: 170000},
		{ID: "3I", Type: repo.Incremental, Parent: "2D", StopTime: at(9), PGVersion: 170000},
		{ID: "4F", Type: repo.Full, StopTime: at(20), PGVersion: 170000},
	} {
		b.Database = "db"
		if err := r.SaveBackup(ctx, &b); err != nil {
			t.Fatal(err)
		}
	}
	r.SaveStatus(ctx, "db", repo.WALStatus{FlushedTime: at(30)})
}

func stepIDs(p *Plan) (ids []string) {
	for _, s := range p.Steps {
		ids = append(ids, s.BackupID)
	}
	return
}

func TestMakePlan(t *testing.T) {
	ctx := context.Background()
	r := newRepo(t)
	saveBackups(t, r)

	cases := []struct {
		name   string
		target Target
		want   string // step IDs joined
	}{
		{"latest", Target{}, "4F"},
		{"between full and diff", Target{Time: at(3)}, "1F"},
		{"after incr", Target{Time: at(10)}, "1F,2D,3I"},
		{"after second full", Target{Time: at(25)}, "4F"},
		{"exactly at a stop time uses the previous backup", Target{Time: at(5)}, "1F"},
	}
	for _, c := range cases {
		p, err := MakePlan(ctx, r, "db", c.target)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := strings.Join(stepIDs(p), ","); got != c.want {
			t.Errorf("%s: steps = %s, want %s", c.name, got, c.want)
		}
		if p.NeedsCombine != (len(p.Steps) > 1) {
			t.Errorf("%s: NeedsCombine = %v", c.name, p.NeedsCombine)
		}
	}
}

func TestMakePlanErrors(t *testing.T) {
	ctx := context.Background()
	r := newRepo(t)
	if _, err := MakePlan(ctx, r, "db", Target{}); err == nil || !strings.Contains(err.Error(), "no backups") {
		t.Fatalf("empty repo: %v", err)
	}
	saveBackups(t, r)
	if _, err := MakePlan(ctx, r, "db", Target{Time: t0}); err == nil || !strings.Contains(err.Error(), "earliest") {
		t.Fatalf("too early: %v", err)
	}
	if _, err := MakePlan(ctx, r, "db", Target{Time: at(40)}); err == nil || !strings.Contains(err.Error(), "newest WAL") {
		t.Fatalf("too late: %v", err)
	}
	if _, err := MakePlan(ctx, r, "db", Target{Name: "nope"}); err == nil {
		t.Fatal("unknown restore point should fail")
	}
}

func TestMakePlanByName(t *testing.T) {
	ctx := context.Background()
	r := newRepo(t)
	saveBackups(t, r)
	r.AddRestorePoint(ctx, "db", repo.RestorePoint{Name: "before-migration", Time: at(7)})

	p, err := MakePlan(ctx, r, "db", Target{Name: "before-migration"})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(stepIDs(p), ","); got != "1F,2D" {
		t.Fatalf("steps = %s", got)
	}
	if p.TargetName != "before-migration" || p.TargetTime == nil || !p.TargetTime.Equal(at(7)) {
		t.Fatalf("target = %q %v", p.TargetName, p.TargetTime)
	}
}

func TestPoints(t *testing.T) {
	ctx := context.Background()
	r := newRepo(t)
	w, err := Points(ctx, r, "db")
	if err != nil || w.Earliest != nil || len(w.Backups) != 0 {
		t.Fatalf("empty window = %+v, %v", w, err)
	}
	saveBackups(t, r)
	w, _ = Points(ctx, r, "db")
	if !w.Earliest.Equal(at(1)) || !w.Latest.Equal(at(30)) || len(w.Backups) != 4 {
		t.Fatalf("window = %v → %v (%d backups)", w.Earliest, w.Latest, len(w.Backups))
	}
}

// makeTar builds a tar archive in memory from name → content (dirs end in /).
func makeTar(t *testing.T, entries map[string]string) []byte {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for name, content := range entries {
		if strings.HasSuffix(name, "/") {
			tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeDir, Mode: 0o700})
			continue
		}
		tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(content))})
		tw.Write([]byte(content))
	}
	tw.Close()
	return buf.Bytes()
}

func TestExtractTar(t *testing.T) {
	dir := t.TempDir()
	data := makeTar(t, map[string]string{
		"base/":            "",
		"base/1/1259":      "pg_class pages",
		"PG_VERSION":       "17\n",
		"pg_wal/00000001x": "wal",
	})
	if err := extractTar(bytes.NewReader(data), dir); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "base/1/1259"))
	if err != nil || string(got) != "pg_class pages" {
		t.Fatalf("file = %q, %v", got, err)
	}
	info, _ := os.Stat(filepath.Join(dir, "PG_VERSION"))
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", info.Mode())
	}
}

func TestExtractTarRejectsUnsafePaths(t *testing.T) {
	for _, evil := range []string{"../escape", "/etc/passwd", "a/../../escape"} {
		data := makeTar(t, map[string]string{evil: "x"})
		if err := extractTar(bytes.NewReader(data), t.TempDir()); err == nil {
			t.Errorf("%q was extracted", evil)
		}
	}
}

// Tablespace links are left out (restore makes its own, to where it put the
// files); any other link is refused.
func TestExtractTarLinks(t *testing.T) {
	cases := []struct {
		name    string
		header  tar.Header
		refused bool
	}{
		{"tablespace link", tar.Header{Name: "pg_tblspc/16384", Typeflag: tar.TypeSymlink, Linkname: "/mnt/ts"}, false},
		{"other symlink", tar.Header{Name: "base/x", Typeflag: tar.TypeSymlink, Linkname: "/etc"}, true},
		{"hard link", tar.Header{Name: "pg_tblspc/16384", Typeflag: tar.TypeLink, Linkname: "/etc/passwd"}, true},
	}
	for _, c := range cases {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		tw.WriteHeader(&c.header)
		tw.Close()
		dir := t.TempDir()
		err := extractTar(&buf, dir)
		if (err != nil) != c.refused || (err != nil && !strings.Contains(err.Error(), "link")) {
			t.Errorf("%s: err = %v", c.name, err)
		}
		if _, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(c.header.Name))); err == nil {
			t.Errorf("%s: a link was created", c.name)
		}
	}
}

func TestWriteRecoveryConfig(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "postgresql.auto.conf"), []byte("# existing\n"), 0o600)
	target := time.Date(2027, 1, 4, 14, 32, 0, 0, time.UTC)
	plan := &Plan{TargetTime: &target}

	cmd := RestoreCommand("/usr/bin/pgbackupgo", "/etc/pg's backup.toml", "shop")
	if err := writeRecoveryConfig(dir, cmd, "", plan); err != nil {
		t.Fatal(err)
	}
	conf, _ := os.ReadFile(filepath.Join(dir, "postgresql.auto.conf"))
	for _, want := range []string{
		"# existing",
		`restore_command = '"/usr/bin/pgbackupgo" --config "/etc/pg''s backup.toml" wal-fetch shop "%f" "%p"'`,
		"recovery_target_time = '2027-01-04 14:32:00+00'",
		"recovery_target_action = 'promote'",
	} {
		if !strings.Contains(string(conf), want) {
			t.Errorf("config missing %q:\n%s", want, conf)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "recovery.signal")); err != nil {
		t.Fatal("recovery.signal not created")
	}

	// Restoring to "latest" replays everything: no target, no action.
	dir2 := t.TempDir()
	writeRecoveryConfig(dir2, cmd, "", &Plan{})
	conf, _ = os.ReadFile(filepath.Join(dir2, "postgresql.auto.conf"))
	if strings.Contains(string(conf), "recovery_target") {
		t.Errorf("latest restore should set no target:\n%s", conf)
	}
}

func TestPrepareEmptyDir(t *testing.T) {
	base := t.TempDir()
	if err := prepareEmptyDir(filepath.Join(base, "new")); err != nil {
		t.Fatal(err)
	}
	if err := prepareEmptyDir(filepath.Join(base, "new")); err != nil {
		t.Fatal("empty existing dir should be accepted")
	}
	os.WriteFile(filepath.Join(base, "new", "PG_VERSION"), []byte("17"), 0o600)
	if err := prepareEmptyDir(filepath.Join(base, "new")); err == nil {
		t.Fatal("non-empty dir must be refused")
	}
}
