// Package pipeline turns raw backup bytes into stored objects and back.
//
// Every object we write (a chunk of a base backup, a WAL segment) goes
// through the same steps:
//
//	plain bytes ─▶ zstd compress ─▶ AES-256-GCM encrypt (optional) ─▶ storage
//
// and restore runs them in reverse. Large streams are cut into chunks and
// processed by several goroutines at once (see chunks.go), which is what
// makes multi-terabyte backups finish in reasonable time.
package pipeline

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/klauspost/compress/zstd"
)

// Every stored object starts with a small header so we can tell how it was
// written, even years later: 4 magic bytes, then one flags byte.
var magic = []byte("PGB1")

const (
	flagEncrypted byte = 1 << 0
	headerLen          = 5  // len(magic) + 1 flags byte
	nonceLen           = 12 // standard AES-GCM nonce size
	KeyLen             = 32 // AES-256
)

// ErrWrongKey means an object could not be decrypted with the configured key.
var ErrWrongKey = errors.New("pipeline: cannot decrypt object (wrong or missing encryption key)")

// Codec compresses and (optionally) encrypts objects. It is safe for
// concurrent use: the zstd encoder/decoder and AES-GCM all support it.
type Codec struct {
	aead cipher.AEAD // nil when encryption is off
	enc  *zstd.Encoder
	dec  *zstd.Decoder
}

// NewCodec builds a Codec. key must be nil (no encryption) or 32 bytes.
func NewCodec(key []byte) (*Codec, error) {
	c := &Codec{}
	if key != nil {
		if len(key) != KeyLen {
			return nil, fmt.Errorf("pipeline: encryption key must be %d bytes, got %d", KeyLen, len(key))
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, err
		}
		if c.aead, err = cipher.NewGCM(block); err != nil {
			return nil, err
		}
	}
	var err error
	// SpeedDefault (~zstd level 3) is a good balance: several hundred MB/s per
	// core with roughly 3:1 compression on typical database pages.
	if c.enc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault)); err != nil {
		return nil, err
	}
	if c.dec, err = zstd.NewReader(nil); err != nil {
		return nil, err
	}
	return c, nil
}

// Encrypted reports whether this codec encrypts objects.
func (c *Codec) Encrypted() bool { return c.aead != nil }

// Encode compresses, then encrypts, plain.
func (c *Codec) Encode(plain []byte) ([]byte, error) {
	compressed := c.enc.EncodeAll(plain, nil)

	var flags byte
	out := make([]byte, 0, headerLen+nonceLen+len(compressed)+32)
	if c.aead == nil {
		out = append(out, magic...)
		out = append(out, flags)
		return append(out, compressed...), nil
	}

	flags |= flagEncrypted
	nonce := make([]byte, nonceLen)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	out = append(out, magic...)
	out = append(out, flags)
	out = append(out, nonce...)
	// The header is passed as "additional data": it isn't secret, but any
	// tampering with it makes decryption fail.
	return c.aead.Seal(out, nonce, compressed, out[:headerLen]), nil
}

// Decode reverses Encode.
func (c *Codec) Decode(stored []byte) ([]byte, error) {
	if len(stored) < headerLen || !bytes.Equal(stored[:len(magic)], magic) {
		return nil, errors.New("pipeline: not a pgbackupgo object (bad header)")
	}
	flags := stored[len(magic)]
	body := stored[headerLen:]

	if flags&flagEncrypted != 0 {
		if c.aead == nil {
			return nil, ErrWrongKey
		}
		if len(body) < nonceLen {
			return nil, errors.New("pipeline: object too short")
		}
		var err error
		body, err = c.aead.Open(nil, body[:nonceLen], body[nonceLen:], stored[:headerLen])
		if err != nil {
			return nil, ErrWrongKey
		}
	}
	return c.dec.DecodeAll(body, nil)
}

// Hash returns the hex SHA-256 of data. Manifests record the hash of every
// chunk's plain bytes, so verify and restore can prove nothing was corrupted.
func Hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
