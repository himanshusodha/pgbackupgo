// Package wal streams Postgres's transaction log into the repository and
// fetches it back during restore.
//
// Streaming works like a standby server: we open a replication connection,
// and Postgres pushes every WAL byte to us as it is written. We collect the
// bytes into segment-sized files and upload each one when it's full. The
// segment still being filled is also uploaded every few seconds as a
// ".partial" file, so a lost server costs at most those few seconds.
//
// The one rule that keeps data safe: we tell Postgres we have WAL only
// AFTER the repository confirmed the upload. Until then Postgres keeps the
// WAL on its own disk (held by our replication slot).
package wal

import (
	"fmt"

	"github.com/himanshusodha/pgbackupgo/internal/repo"
)

// segmentBuffer collects streamed WAL bytes into one segment file.
//
// It holds exactly one segment (16 MB by default), zero-filled, and knows
// which LSN range it covers. Keeping it separate from the network code
// makes the byte bookkeeping easy to test.
type segmentBuffer struct {
	segSize  uint64
	timeline uint32
	segNo    uint64 // segment currently being filled
	data     []byte // segSize bytes; unwritten parts are zero
	end      uint64 // LSN just after the last byte received
}

// completedSegment is a full segment ready to upload.
type completedSegment struct {
	Name string
	Data []byte
	End  uint64 // LSN at the end of this segment
}

// newSegmentBuffer starts at startLSN, which must be the start of a segment
// (we always stream whole segments, so every uploaded file is complete).
func newSegmentBuffer(timeline uint32, startLSN, segSize uint64) *segmentBuffer {
	return &segmentBuffer{
		segSize:  segSize,
		timeline: timeline,
		segNo:    repo.SegmentNo(startLSN, segSize),
		data:     make([]byte, segSize),
		end:      startLSN,
	}
}

// name is the file name of the segment being filled.
func (b *segmentBuffer) name() string {
	return repo.SegmentName(b.timeline, b.segNo, b.segSize)
}

// write adds WAL bytes that start at lsn, returning any segments that this
// completed. Postgres sends WAL in order without gaps, so lsn must equal
// the end of what we already have.
func (b *segmentBuffer) write(lsn uint64, data []byte) ([]completedSegment, error) {
	if lsn != b.end {
		return nil, fmt.Errorf("WAL stream gap: expected data at %s, got %s",
			repo.FormatLSN(b.end), repo.FormatLSN(lsn))
	}
	var done []completedSegment
	for len(data) > 0 {
		offset := lsn - b.segNo*b.segSize
		n := min(uint64(len(data)), b.segSize-offset)
		copy(b.data[offset:], data[:n])
		data = data[n:]
		lsn += n
		b.end = lsn

		if offset+n == b.segSize { // segment full: hand it over, start the next
			done = append(done, completedSegment{Name: b.name(), Data: b.data, End: lsn})
			b.segNo++
			b.data = make([]byte, b.segSize)
		}
	}
	return done, nil
}
