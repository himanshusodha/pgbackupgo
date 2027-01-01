package pipeline

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

func newKey(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, KeyLen)
	if _, err := rand.Read(k); err != nil {
		t.Fatal(err)
	}
	return k
}

func TestCodecRoundTrip(t *testing.T) {
	plain := bytes.Repeat([]byte("postgres page data "), 1000)
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"plain", nil},
		{"encrypted", newKey(t)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewCodec(tc.key)
			if err != nil {
				t.Fatal(err)
			}
			stored, err := c.Encode(plain)
			if err != nil {
				t.Fatal(err)
			}
			if len(stored) >= len(plain) {
				t.Errorf("expected compression: %d >= %d", len(stored), len(plain))
			}
			got, err := c.Decode(stored)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, plain) {
				t.Fatal("round trip changed the data")
			}
		})
	}
}

func TestCodecEncryptedIsNotReadable(t *testing.T) {
	c, _ := NewCodec(newKey(t))
	stored, _ := c.Encode([]byte("secret customer data secret customer data"))
	if bytes.Contains(stored, []byte("secret")) {
		t.Fatal("encrypted object contains plain text")
	}
}

func TestCodecWrongKey(t *testing.T) {
	writer, _ := NewCodec(newKey(t))
	stored, _ := writer.Encode([]byte("data"))

	other, _ := NewCodec(newKey(t))
	if _, err := other.Decode(stored); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("wrong key: err = %v, want ErrWrongKey", err)
	}
	noKey, _ := NewCodec(nil)
	if _, err := noKey.Decode(stored); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("missing key: err = %v, want ErrWrongKey", err)
	}
}

func TestCodecDetectsTampering(t *testing.T) {
	c, _ := NewCodec(newKey(t))
	stored, _ := c.Encode([]byte("important"))
	stored[len(stored)-1] ^= 0xff
	if _, err := c.Decode(stored); err == nil {
		t.Fatal("tampered object decoded without error")
	}
}

func TestCodecRejectsBadKeyLength(t *testing.T) {
	if _, err := NewCodec([]byte("short")); err == nil {
		t.Fatal("expected error for a short key")
	}
}

func TestChunkWriterAndDownload(t *testing.T) {
	ctx := context.Background()
	store, _ := storage.NewLocal(t.TempDir())
	codec, _ := NewCodec(newKey(t))

	// 10 KB of random data in 1 KB chunks with 3 workers: 10 chunks,
	// uploaded out of order, must come back in order.
	data := make([]byte, 10*1024+123)
	rand.Read(data)

	w := NewChunkWriter(ctx, store, codec, 1024, 3, func(i int) string {
		return fmt.Sprintf("db/backups/b1/base.tar/%06d", i)
	})
	// Write in odd-sized pieces to exercise chunk boundaries.
	for r := bytes.NewReader(data); ; {
		piece := make([]byte, 700)
		n, err := r.Read(piece)
		if n > 0 {
			if _, werr := w.Write(piece[:n]); werr != nil {
				t.Fatal(werr)
			}
		}
		if err == io.EOF {
			break
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	chunks := w.Chunks()
	if len(chunks) != 11 {
		t.Fatalf("got %d chunks, want 11", len(chunks))
	}
	var total int64
	for i, c := range chunks {
		total += c.Size
		if !strings.HasSuffix(c.Key, fmt.Sprintf("%06d", i)) {
			t.Fatalf("chunk %d has key %s", i, c.Key)
		}
	}
	if total != int64(len(data)) {
		t.Fatalf("chunk sizes add up to %d, want %d", total, len(data))
	}

	var out bytes.Buffer
	if err := Download(ctx, store, codec, chunks, 4, &out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("downloaded data differs from the original")
	}
}

func TestChunkWriterEmptyStream(t *testing.T) {
	ctx := context.Background()
	store, _ := storage.NewLocal(t.TempDir())
	codec, _ := NewCodec(nil)
	w := NewChunkWriter(ctx, store, codec, 1024, 2, func(i int) string { return fmt.Sprintf("e/%d", i) })
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if n := len(w.Chunks()); n != 1 {
		t.Fatalf("empty stream should give 1 chunk, got %d", n)
	}
	var out bytes.Buffer
	if err := Download(ctx, store, codec, w.Chunks(), 1, &out); err != nil || out.Len() != 0 {
		t.Fatalf("download empty: %v, %d bytes", err, out.Len())
	}
}

func TestDownloadDetectsCorruption(t *testing.T) {
	ctx := context.Background()
	store, _ := storage.NewLocal(t.TempDir())
	codec, _ := NewCodec(nil)
	w := NewChunkWriter(ctx, store, codec, 16, 1, func(i int) string { return fmt.Sprintf("c/%d", i) })
	w.Write([]byte("0123456789abcdef0123456789abcdef"))
	w.Close()
	chunks := w.Chunks()

	// Replace chunk 1 with a validly encoded object holding different bytes.
	evil, _ := codec.Encode([]byte("XXXXXXXXXXXXXXXX"))
	store.Put(ctx, chunks[1].Key, evil)

	err := Download(ctx, store, codec, chunks, 2, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("err = %v, want checksum mismatch", err)
	}
	if err := VerifyChunk(ctx, store, codec, chunks[0]); err != nil {
		t.Fatalf("chunk 0 should verify: %v", err)
	}
}

// failingStore fails every Put, to check errors surface from background uploads.
type failingStore struct{ storage.Store }

func (failingStore) Put(context.Context, string, []byte) error { return errors.New("disk full") }

func TestChunkWriterReportsUploadErrors(t *testing.T) {
	codec, _ := NewCodec(nil)
	w := NewChunkWriter(context.Background(), failingStore{}, codec, 4, 2, func(i int) string { return fmt.Sprint(i) })
	w.Write([]byte("0123456789"))
	err := w.Close()
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("err = %v, want disk full", err)
	}
}
