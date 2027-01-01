package storage

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeS3 answers PUT like S3 does, including "If-None-Match: *".
func fakeS3(t *testing.T, conditional bool) (*S3, map[string]int) {
	t.Helper()
	var mu sync.Mutex
	sizes := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("If-None-Match") == "*" {
			code, status := "", 0
			switch {
			case !conditional:
				code, status = "NotImplemented", http.StatusNotImplemented
			case sizes[r.URL.Path] > 0:
				code, status = "PreconditionFailed", http.StatusPreconditionFailed
			}
			if status != 0 {
				w.WriteHeader(status)
				io.WriteString(w, "<Error><Code>"+code+"</Code></Error>")
				return
			}
		}
		sizes[r.URL.Path] = len(body)
		w.Header().Set("ETag", `"x"`)
	}))
	t.Cleanup(srv.Close)
	s, err := NewS3(S3Config{Endpoint: strings.TrimPrefix(srv.URL, "http://"), Bucket: "bucket",
		Region: "us-east-1", AccessKey: "a", SecretKey: "b", Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	return s, sizes
}

func TestS3Create(t *testing.T) {
	ctx := context.Background()
	s, _ := fakeS3(t, true)
	if ok, err := s.Create(ctx, "lock", []byte("one")); !ok || err != nil {
		t.Fatalf("first create = %v %v", ok, err)
	}
	if ok, err := s.Create(ctx, "lock", []byte("two")); ok || err != nil {
		t.Fatalf("second create = %v %v", ok, err)
	}
	old, _ := fakeS3(t, false)
	if _, err := old.Create(ctx, "lock", []byte("one")); err != ErrUnsupported {
		t.Fatalf("err = %v, want ErrUnsupported", err)
	}
}

func TestUploadLimit(t *testing.T) {
	s, sizes := fakeS3(t, true)
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("x"), 256<<10)
	for name, store := range map[string]Store{"s3": s, "local": local} {
		// 256 KiB at 1024 KiB/s: about 0.19 s after the first 64 KiB burst.
		ctx := WithLimiter(context.Background(), NewLimiter(1024))
		start := time.Now()
		if err := store.Put(ctx, "obj", data); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if took := time.Since(start); took < 150*time.Millisecond {
			t.Errorf("%s: not throttled, took %v", name, took)
		}
	}
	// The request body may carry a little signing framing on top.
	if n := sizes["/bucket/obj"]; n < len(data) {
		t.Errorf("s3 received %d bytes", n)
	}
	if got, err := local.Get(context.Background(), "obj"); err != nil || !bytes.Equal(got, data) {
		t.Errorf("local content differs: %v", err)
	}
}

func TestLimiterReserve(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	l := NewLimiter(1) // 1024 bytes a second
	for i, want := range []time.Duration{0, time.Second, 2 * time.Second} {
		if got := l.reserve(1024, now); got != want {
			t.Errorf("reserve %d: wait %v, want %v", i, got, want)
		}
	}
	// Idle time is not saved up.
	if got := l.reserve(1024, now.Add(time.Hour)); got != 0 {
		t.Errorf("after idling: wait %v", got)
	}
	if NewLimiter(0) != nil {
		t.Error("0 must mean no limit")
	}
}

func TestLimitedUploadStopsWithContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	local, _ := NewLocal(t.TempDir())
	if err := local.Put(WithLimiter(ctx, NewLimiter(1)), "obj", make([]byte, 1<<20)); err == nil {
		t.Fatal("expected the context to end the upload")
	}
	if ok, _ := local.Exists(context.Background(), "obj"); ok {
		t.Fatal("half an object was stored")
	}
}

func TestLocalCreate(t *testing.T) {
	ctx := context.Background()
	l, _ := NewLocal(t.TempDir())
	if ok, err := l.Create(ctx, "a/b", []byte("one")); !ok || err != nil {
		t.Fatalf("create = %v %v", ok, err)
	}
	if ok, err := l.Create(ctx, "a/b", []byte("two")); ok || err != nil {
		t.Fatalf("second create = %v %v", ok, err)
	}
	if got, _ := l.Get(ctx, "a/b"); string(got) != "one" {
		t.Fatalf("content = %q", got)
	}
	if keys, _ := l.List(ctx, "a/"); len(keys) != 1 {
		t.Fatalf("keys = %v", keys)
	}
}
