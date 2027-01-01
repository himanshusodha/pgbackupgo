package verify

import (
	"context"
	"strings"
	"testing"

	"github.com/himanshusodha/pgbackupgo/internal/pipeline"
	"github.com/himanshusodha/pgbackupgo/internal/repo"
	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

const seg = 16 << 20

func setup(t *testing.T) (*repo.Repo, *repo.Backup) {
	t.Helper()
	ctx := context.Background()
	store, _ := storage.NewLocal(t.TempDir())
	codec, _ := pipeline.NewCodec(nil)
	r := &repo.Repo{Store: store, Codec: codec, ChunkSize: 8, Workers: 2}

	b := &repo.Backup{ID: "20270101T000000F", Database: "db", Type: repo.Full, StartLSN: "0/2000000", SegmentSize: seg}
	w := pipeline.NewChunkWriter(ctx, store, codec, 8, 2, func(i int) string {
		return repo.ChunkKey("db", b.ID, "base.tar", i)
	})
	w.Write([]byte("0123456789abcdefghij")) // 3 chunks
	w.Close()
	b.Archives = []repo.Archive{{Name: "base.tar", Chunks: w.Chunks()}}
	r.SaveBackup(ctx, b)
	return r, b
}

func TestVerifyHealthyRepo(t *testing.T) {
	ctx := context.Background()
	r, _ := setup(t)
	for _, n := range []string{"000000010000000000000002", "000000010000000000000003", "000000010000000000000004.partial"} {
		r.PutWAL(ctx, "db", n, []byte("wal"))
	}
	for _, deep := range []bool{false, true} {
		rep, err := Run(ctx, r, "db", deep)
		if err != nil {
			t.Fatal(err)
		}
		if !rep.OK || rep.Backups[0].Chunks != 3 || rep.WALSegments != 3 {
			t.Fatalf("deep=%v: report = %+v", deep, rep)
		}
	}
}

func TestVerifyFindsMissingChunk(t *testing.T) {
	ctx := context.Background()
	r, b := setup(t)
	r.Store.Delete(ctx, b.Archives[0].Chunks[1].Key)

	rep, _ := Run(ctx, r, "db", false)
	if rep.OK || !strings.Contains(strings.Join(rep.Backups[0].Problems, " "), "missing chunk") {
		t.Fatalf("report = %+v", rep.Backups[0])
	}
}

func TestVerifyDeepFindsCorruption(t *testing.T) {
	ctx := context.Background()
	r, b := setup(t)
	evil, _ := r.Codec.Encode([]byte("XXXXXXXX"))
	r.Store.Put(ctx, b.Archives[0].Chunks[0].Key, evil)

	if rep, _ := Run(ctx, r, "db", false); !rep.OK {
		t.Fatal("quick check only looks at presence and should pass")
	}
	rep, _ := Run(ctx, r, "db", true)
	if rep.OK || !strings.Contains(strings.Join(rep.Backups[0].Problems, " "), "checksum") {
		t.Fatalf("deep check missed corruption: %+v", rep.Backups[0])
	}
}

func TestVerifyFindsWALGaps(t *testing.T) {
	ctx := context.Background()
	r, _ := setup(t)
	for _, n := range []string{"000000010000000000000002", "000000010000000000000005"} {
		r.PutWAL(ctx, "db", n, []byte("wal"))
	}
	rep, _ := Run(ctx, r, "db", false)
	if rep.OK || rep.MissingCount != 2 {
		t.Fatalf("report = %+v", rep)
	}
	if rep.MissingWAL[0] != "000000010000000000000003" || rep.MissingWAL[1] != "000000010000000000000004" {
		t.Fatalf("missing = %v", rep.MissingWAL)
	}
}
