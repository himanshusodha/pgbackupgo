package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// decodeAWSChunks strips the "size;signature" framing of a streaming upload.
func decodeAWSChunks(b []byte) []byte {
	var out []byte
	for {
		head, rest, ok := bytes.Cut(b, []byte("\r\n"))
		if !ok {
			return out
		}
		size, _, _ := strings.Cut(string(head), ";")
		n, err := strconv.ParseInt(size, 16, 64)
		if err != nil || n == 0 || int(n) > len(rest) {
			return out
		}
		out = append(out, rest[:n]...)
		b = bytes.TrimPrefix(rest[n:], []byte("\r\n"))
	}
}

// Chunks are bigger than the client's part size, so they go up in parallel
// parts read with ReadAt. A limited upload must still arrive intact.
func TestUploadLimitMultipart(t *testing.T) {
	var mu sync.Mutex
	parts := map[int][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
			body = decodeAWSChunks(body)
		}
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && q.Has("uploads"):
			io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>")
		case r.Method == http.MethodPut && q.Get("partNumber") != "":
			n, _ := strconv.Atoi(q.Get("partNumber"))
			mu.Lock()
			parts[n] = body
			mu.Unlock()
			w.Header().Set("ETag", `"p"`)
		case r.Method == http.MethodPost && q.Has("uploadId"):
			io.WriteString(w, "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>obj</Key><ETag>\"x\"</ETag></CompleteMultipartUploadResult>")
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	s, err := NewS3(S3Config{Endpoint: strings.TrimPrefix(srv.URL, "http://"), Bucket: "bucket",
		Region: "us-east-1", AccessKey: "a", SecretKey: "b", Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 40<<20)
	rand.Read(data)
	// Fast enough to keep the test short, slow enough to go through the limiter.
	if err := s.Put(WithLimiter(context.Background(), NewLimiter(200<<10)), "obj", data); err != nil {
		t.Fatal(err)
	}
	var numbers []int
	for n := range parts {
		numbers = append(numbers, n)
	}
	slices.Sort(numbers)
	var got []byte
	for _, n := range numbers {
		got = append(got, parts[n]...)
	}
	if len(numbers) < 2 || !bytes.Equal(got, data) {
		t.Fatalf("%d parts, %d bytes, content equal: %v", len(numbers), len(got), bytes.Equal(got, data))
	}
}
