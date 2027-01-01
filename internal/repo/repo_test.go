package repo

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

const seg16MB = 16 << 20

func newTestRepo(t *testing.T) *Repo {
	t.Helper()
	store, err := storage.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	codec, _ := pipeline.NewCodec(nil)
	return &Repo{Store: store, Codec: codec, ChunkSize: 1024, Workers: 2}
}

func TestLSN(t *testing.T) {
	lsn, err := ParseLSN("16/B374D848")
	if err != nil || lsn != 0x16B374D848 {
		t.Fatalf("ParseLSN = %X, %v", lsn, err)
	}
	if s := FormatLSN(0x16B374D848); s != "16/B374D848" {
		t.Fatalf("FormatLSN = %s", s)
	}
	if s := FormatLSN(0); s != "0/0" {
		t.Fatalf("FormatLSN(0) = %s", s)
	}
	for _, bad := range []string{"", "16", "x/1", "1/zz"} {
		if _, err := ParseLSN(bad); err == nil {
			t.Errorf("ParseLSN(%q) should fail", bad)
		}
	}
}

func TestSegmentNames(t *testing.T) {
	// Values checked against pg_walfile_name() on a 16 MB cluster.
	cases := []struct {
		lsn  string
		tli  uint32
		name string
	}{
		{"0/1000000", 1, "000000010000000000000001"},
		{"0/16B3748", 1, "000000010000000000000001"},
		{"1/0", 1, "000000010000000100000000"},
		{"A/F3000010", 2, "000000020000000A000000F3"},
	}
	for _, c := range cases {
		lsn, _ := ParseLSN(c.lsn)
		segNo := SegmentNo(lsn, seg16MB)
		if got := SegmentName(c.tli, segNo, seg16MB); got != c.name {
			t.Errorf("SegmentName(%s) = %s, want %s", c.lsn, got, c.name)
		}
		tli, back, partial, ok := ParseSegmentName(c.name+".partial", seg16MB)
		if !ok || tli != c.tli || back != segNo || !partial {
			t.Errorf("ParseSegmentName(%s) = %d %d %v %v", c.name, tli, back, partial, ok)
		}
	}
	// Other segment sizes change the split between the two halves.
	if got := SegmentName(1, 64, 64<<20); got != "000000010000000100000000" {
		t.Errorf("64MB segments: %s", got)
	}
	if _, _, _, ok := ParseSegmentName("00000002.history", seg16MB); ok {
		t.Error("history file parsed as segment")
	}
	if !IsHistoryFile("00000002.history") || IsHistoryFile("000000010000000000000001") {
		t.Error("IsHistoryFile wrong")
	}
	if HistoryName(3) != "00000003.history" {
		t.Error("HistoryName wrong")
	}
}

func TestBackupIDs(t *testing.T) {
	ts := time.Date(2027, 1, 4, 2, 0, 0, 0, time.UTC)
	if id := NewBackupID(ts, Full); id != "20270104T020000F" {
		t.Fatalf("id = %s", id)
	}
	if id := NewBackupID(ts, Incremental); id != "20270104T020000I" {
		t.Fatalf("id = %s", id)
	}
	back, ok := backupIDTime("20270104T020000D")
	if !ok || !back.Equal(ts) {
		t.Fatalf("backupIDTime = %v %v", back, ok)
	}
	for in, want := range map[string]BackupType{"full": Full, "DIFF": Differential, "incremental": Incremental} {
		if got, err := ParseBackupType(in); err != nil || got != want {
			t.Errorf("ParseBackupType(%s) = %s, %v", in, got, err)
		}
	}
	if _, err := ParseBackupType("weekly"); err == nil {
		t.Error("unknown type accepted")
	}
}

// mk builds a manifest for tests.
func mk(id string, typ BackupType, parent, startLSN string) Backup {
	return Backup{ID: id, Database: "db", Type: typ, Parent: parent, StartLSN: startLSN, SegmentSize: seg16MB}
}

func TestChain(t *testing.T) {
	backups := []Backup{
		mk("1F", Full, "", "0/1000000"),
		mk("2D", Differential, "1F", "0/3000000"),
		mk("3I", Incremental, "2D", "0/5000000"),
		mk("4F", Full, "", "0/7000000"),
	}
	chain, err := Chain(backups, "3I")
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, b := range chain {
		ids = append(ids, b.ID)
	}
	if !reflect.DeepEqual(ids, []string{"1F", "2D", "3I"}) {
		t.Fatalf("chain = %v", ids)
	}
	if c, _ := Chain(backups, "4F"); len(c) != 1 {
		t.Fatalf("full backup chain should be itself, got %d", len(c))
	}
	if _, err := Chain(backups[1:], "3I"); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("broken chain: err = %v", err)
	}
}

func TestSaveListLoadDeleteBackups(t *testing.T) {
	ctx := context.Background()
	r := newTestRepo(t)

	b1 := mk("20270101T000000F", Full, "", "0/1000000")
	b2 := mk("20270102T000000I", Incremental, b1.ID, "0/3000000")
	for _, b := range []*Backup{&b2, &b1} { // save out of order
		w := pipeline.NewChunkWriter(ctx, r.Store, r.Codec, r.ChunkSize, 1, func(i int) string {
			return ChunkKey("db", b.ID, "base.tar", i)
		})
		w.Write([]byte("tar bytes for " + b.ID))
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		b.Archives = []Archive{{Name: "base.tar", Chunks: w.Chunks()}}
		if err := r.SaveBackup(ctx, b); err != nil {
			t.Fatal(err)
		}
	}

	list, err := r.ListBackups(ctx, "db")
	if err != nil || len(list) != 2 || list[0].ID != b1.ID {
		t.Fatalf("ListBackups = %+v, %v", list, err)
	}
	data, err := r.ReadArchive(ctx, &list[1], "base.tar")
	if err != nil || string(data) != "tar bytes for "+b2.ID {
		t.Fatalf("ReadArchive = %q, %v", data, err)
	}
	if list[0].Size() != int64(len("tar bytes for "+b1.ID)) || list[0].StoredSize() == 0 {
		t.Fatalf("sizes wrong: %d %d", list[0].Size(), list[0].StoredSize())
	}

	if err := r.DeleteBackup(ctx, "db", b2.ID); err != nil {
		t.Fatal(err)
	}
	list, _ = r.ListBackups(ctx, "db")
	if len(list) != 1 {
		t.Fatalf("after delete: %d backups", len(list))
	}
	if _, err := r.LoadBackup(ctx, "db", b2.ID); err == nil {
		t.Fatal("deleted backup still loads")
	}
}

func TestIncompleteBackups(t *testing.T) {
	ctx := context.Background()
	r := newTestRepo(t)
	r.Store.Put(ctx, ChunkKey("db", "20200101T000000F", "base.tar", 0), []byte("x")) // crashed
	done := mk("20270101T000000F", Full, "", "0/1000000")
	r.SaveBackup(ctx, &done)

	ids, err := r.IncompleteBackups(ctx, "db")
	if err != nil || !reflect.DeepEqual(ids, []string{"20200101T000000F"}) {
		t.Fatalf("IncompleteBackups = %v, %v", ids, err)
	}
	// Retention removes it because it is older than a day.
	plan, err := r.ApplyRetention(ctx, "db", Policy{}, time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
	if err != nil || len(plan.Incomplete) != 1 {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
	if ids, _ := r.IncompleteBackups(ctx, "db"); len(ids) != 0 {
		t.Fatalf("still incomplete: %v", ids)
	}
}

func TestPlanRetention(t *testing.T) {
	backups := []Backup{
		mk("1F", Full, "", "0/1000000"),          // segment 1
		mk("2I", Incremental, "1F", "0/2000000"), // child of an old full
		mk("3F", Full, "", "0/5000000"),          // segment 5
		mk("4D", Differential, "3F", "0/6000000"),
		mk("5F", Full, "", "0/9000000"),
		mk("6I", Incremental, "9X", "0/A000000"), // parent missing: broken chain
	}
	wal := []string{
		"000000010000000000000001",
		"000000010000000000000004",
		"000000010000000000000005",
		"000000010000000000000009",
		"00000001000000000000000A.partial",
		"000000010000000000000009.partial", // stale: complete segment exists
		"00000002.history",
	}

	plan := PlanRetention(backups, wal, Policy{KeepFull: 2}, time.Now())
	ids := func(bs []Backup) (out []string) {
		for _, b := range bs {
			out = append(out, b.ID)
		}
		return
	}
	if got := ids(plan.Keep); !reflect.DeepEqual(got, []string{"3F", "4D", "5F"}) {
		t.Errorf("keep = %v", got)
	}
	if got := ids(plan.Delete); !reflect.DeepEqual(got, []string{"1F", "2I", "6I"}) {
		t.Errorf("delete = %v", got)
	}
	wantWAL := []string{"000000010000000000000001", "000000010000000000000004", "000000010000000000000009.partial"}
	if !reflect.DeepEqual(plan.DeleteWAL, wantWAL) {
		t.Errorf("delete WAL = %v, want %v", plan.DeleteWAL, wantWAL)
	}

	// keepFull = 0 keeps every backup with a valid chain.
	if all := PlanRetention(backups[:5], wal, Policy{}, time.Now()); len(all.Delete) != 0 {
		t.Errorf("keep all deleted %v", ids(all.Delete))
	}
	// No backups: never delete WAL.
	if p := PlanRetention(nil, wal, Policy{KeepFull: 1}, time.Now()); len(p.DeleteWAL) != 0 {
		t.Errorf("deleted WAL with no backups: %v", p.DeleteWAL)
	}
}

func TestWALAndStatusAndRestorePoints(t *testing.T) {
	ctx := context.Background()
	r := newTestRepo(t)

	if s, err := r.LoadStatus(ctx, "db"); s != nil || err != nil {
		t.Fatalf("empty status = %v, %v", s, err)
	}
	r.PutWAL(ctx, "db", "000000010000000000000002", []byte("segment two"))
	r.PutWAL(ctx, "db", "000000010000000000000001", []byte("segment one"))
	names, _ := r.ListWAL(ctx, "db")
	if !reflect.DeepEqual(names, []string{"000000010000000000000001", "000000010000000000000002"}) {
		t.Fatalf("ListWAL = %v", names)
	}
	data, err := r.GetWAL(ctx, "db", "000000010000000000000002")
	if err != nil || string(data) != "segment two" {
		t.Fatalf("GetWAL = %q, %v", data, err)
	}
	if ok, _ := r.HasWAL(ctx, "db", "000000010000000000000009"); ok {
		t.Fatal("HasWAL true for missing segment")
	}

	now := time.Now().UTC().Truncate(time.Second)
	r.SaveStatus(ctx, "db", WALStatus{Timeline: 1, FlushedLSN: "0/2000000", FlushedTime: now, SegmentSize: seg16MB})
	s, err := r.LoadStatus(ctx, "db")
	if err != nil || s.FlushedLSN != "0/2000000" || !s.FlushedTime.Equal(now) {
		t.Fatalf("status = %+v, %v", s, err)
	}

	r.AddRestorePoint(ctx, "db", RestorePoint{Name: "before-migration", LSN: "0/1500000", Time: now})
	r.AddRestorePoint(ctx, "db", RestorePoint{Name: "after-migration", LSN: "0/1600000", Time: now})
	points, err := r.ListRestorePoints(ctx, "db")
	if err != nil || len(points) != 2 || points[0].Name != "before-migration" {
		t.Fatalf("points = %+v, %v", points, err)
	}
}
