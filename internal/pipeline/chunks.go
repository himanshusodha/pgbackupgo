package pipeline

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/himanshusodha/pgbackupgo/internal/storage"
)

// Chunk describes one stored piece of a larger stream (for example, 32 MB
// of a base backup tar file). Manifests keep a list of these.
type Chunk struct {
	Key        string `json:"key"`         // where it lives in storage
	Size       int64  `json:"size"`        // plain size in bytes
	StoredSize int64  `json:"stored_size"` // size after compression + encryption
	SHA256     string `json:"sha256"`      // hash of the plain bytes
}

// ChunkWriter is an io.Writer that cuts everything written to it into
// fixed-size chunks and uploads them in parallel.
//
// Memory use is bounded: at most `workers` chunks are in flight, so a 5 TB
// backup uses the same memory as a 5 GB one. When all workers are busy,
// Write blocks, which naturally slows the reader down (backpressure).
//
//	w := NewChunkWriter(ctx, store, codec, 32<<20, 4, keyFn)
//	io.Copy(w, tarStream)
//	err := w.Close()       // waits for the last uploads
//	chunks := w.Chunks()   // in order, ready for the manifest
type ChunkWriter struct {
	ctx       context.Context
	store     storage.Store
	codec     *Codec
	chunkSize int
	keyFn     func(index int) string

	buf    []byte        // the chunk currently being filled
	next   int           // index of the next chunk to hand out
	slots  chan struct{} // limits concurrent uploads
	wg     sync.WaitGroup
	mu     sync.Mutex
	chunks []Chunk // results, indexed by chunk number
	err    error   // first upload error, if any
	closed bool
}

// NewChunkWriter creates a ChunkWriter. keyFn names chunk number i in storage.
func NewChunkWriter(ctx context.Context, store storage.Store, codec *Codec, chunkSize, workers int, keyFn func(int) string) *ChunkWriter {
	if workers < 1 {
		workers = 1
	}
	return &ChunkWriter{
		ctx:       ctx,
		store:     store,
		codec:     codec,
		chunkSize: chunkSize,
		keyFn:     keyFn,
		buf:       make([]byte, 0, chunkSize),
		slots:     make(chan struct{}, workers),
	}
}

// Write buffers p and uploads every full chunk.
func (w *ChunkWriter) Write(p []byte) (int, error) {
	if err := w.firstError(); err != nil {
		return 0, err
	}
	written := 0
	for len(p) > 0 {
		n := min(w.chunkSize-len(w.buf), len(p))
		w.buf = append(w.buf, p[:n]...)
		p = p[n:]
		written += n
		if len(w.buf) == w.chunkSize {
			if err := w.flush(); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

// flush hands the current buffer to an upload goroutine.
func (w *ChunkWriter) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	data := w.buf
	w.buf = make([]byte, 0, w.chunkSize)
	index := w.next
	w.next++

	// Wait for a free upload slot (this is where backpressure happens).
	select {
	case w.slots <- struct{}{}:
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		defer func() { <-w.slots }()
		chunk, err := uploadChunk(w.ctx, w.store, w.codec, w.keyFn(index), data)
		w.record(index, chunk, err)
	}()
	return w.firstError()
}

// uploadChunk encodes and stores one chunk.
func uploadChunk(ctx context.Context, store storage.Store, codec *Codec, key string, data []byte) (Chunk, error) {
	stored, err := codec.Encode(data)
	if err != nil {
		return Chunk{}, err
	}
	if err := store.Put(ctx, key, stored); err != nil {
		return Chunk{}, fmt.Errorf("upload %s: %w", key, err)
	}
	return Chunk{Key: key, Size: int64(len(data)), StoredSize: int64(len(stored)), SHA256: Hash(data)}, nil
}

func (w *ChunkWriter) record(index int, c Chunk, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil && w.err == nil {
		w.err = err
	}
	for len(w.chunks) <= index {
		w.chunks = append(w.chunks, Chunk{})
	}
	w.chunks[index] = c
}

func (w *ChunkWriter) firstError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// Close uploads whatever is left in the buffer and waits for all uploads.
// An empty stream still produces one (empty) chunk, so every archive in a
// manifest has at least one object and restores stay uniform.
func (w *ChunkWriter) Close() error {
	if w.closed {
		return w.firstError()
	}
	w.closed = true
	var err error
	switch {
	case len(w.buf) > 0:
		err = w.flush() // the last, partly filled chunk
	case w.next == 0:
		err = w.flushEmpty() // nothing was ever written
	}
	w.wg.Wait()
	if err != nil {
		return err
	}
	return w.firstError()
}

// flushEmpty stores a zero-length chunk (flush skips empty buffers).
func (w *ChunkWriter) flushEmpty() error {
	index := w.next
	w.next++
	chunk, err := uploadChunk(w.ctx, w.store, w.codec, w.keyFn(index), nil)
	w.record(index, chunk, err)
	return err
}

// Chunks returns the uploaded chunks in stream order. Call after Close.
func (w *ChunkWriter) Chunks() []Chunk {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Chunk(nil), w.chunks...)
}

// Download fetches chunks in parallel and writes their plain bytes to out
// in the original order. Each chunk's hash is checked, so corruption in
// storage is caught instead of silently restored.
//
// At most `workers` chunks are held in memory at once.
func Download(ctx context.Context, store storage.Store, codec *Codec, chunks []Chunk, workers int, out io.Writer) error {
	if workers < 1 {
		workers = 1
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		data []byte
		err  error
	}
	// One result channel per chunk, so the writer can consume strictly in order.
	results := make([]chan result, len(chunks))
	for i := range results {
		results[i] = make(chan result, 1)
	}
	slots := make(chan struct{}, workers)

	// Producer: start downloads in order, never more than `workers` ahead
	// of the writer (the writer frees a slot after writing each chunk).
	go func() {
		for i, c := range chunks {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			go func() {
				data, err := downloadChunk(ctx, store, codec, c)
				results[i] <- result{data, err}
			}()
		}
	}()

	// Writer: consume results in order.
	for i := range chunks {
		var r result
		select {
		case r = <-results[i]:
		case <-ctx.Done():
			return ctx.Err()
		}
		if r.err != nil {
			return r.err
		}
		if _, err := out.Write(r.data); err != nil {
			return err
		}
		<-slots
	}
	return nil
}

// downloadChunk fetches, decodes and verifies one chunk.
func downloadChunk(ctx context.Context, store storage.Store, codec *Codec, c Chunk) ([]byte, error) {
	stored, err := store.Get(ctx, c.Key)
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", c.Key, err)
	}
	data, err := codec.Decode(stored)
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", c.Key, err)
	}
	if Hash(data) != c.SHA256 {
		return nil, fmt.Errorf("chunk %s is corrupted: checksum mismatch", c.Key)
	}
	return data, nil
}

// VerifyChunk downloads one chunk and checks its hash without keeping the data.
func VerifyChunk(ctx context.Context, store storage.Store, codec *Codec, c Chunk) error {
	_, err := downloadChunk(ctx, store, codec, c)
	return err
}
