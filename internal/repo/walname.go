package repo

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Postgres writes its transaction log (WAL) into fixed-size files called
// segments, 16 MB each by default. A position in the log is an LSN ("log
// sequence number"), printed like "0/16B3748": a 64-bit byte offset.
//
// A segment's file name is 24 hex digits: 8 for the timeline, then the
// segment number split into two 8-digit halves:
//
//	000000010000000A000000F3
//	└timeline┘└─high─┘└─low──┘
//
// These helpers convert between the three forms.

// ParseLSN parses "X/Y" into a byte position.
func ParseLSN(s string) (uint64, error) {
	hi, lo, ok := strings.Cut(s, "/")
	if !ok {
		return 0, fmt.Errorf("invalid LSN %q", s)
	}
	h, err1 := strconv.ParseUint(hi, 16, 32)
	l, err2 := strconv.ParseUint(lo, 16, 32)
	if err1 != nil || err2 != nil {
		return 0, fmt.Errorf("invalid LSN %q", s)
	}
	return h<<32 | l, nil
}

// FormatLSN prints a byte position the way Postgres does.
func FormatLSN(lsn uint64) string {
	return fmt.Sprintf("%X/%X", lsn>>32, uint32(lsn))
}

// SegmentName returns the file name of segment number segNo on a timeline.
func SegmentName(timeline uint32, segNo, segSize uint64) string {
	perID := uint64(0x100000000) / segSize // segments per "high" value
	return fmt.Sprintf("%08X%08X%08X", timeline, segNo/perID, segNo%perID)
}

var segmentRe = regexp.MustCompile(`^([0-9A-F]{8})([0-9A-F]{8})([0-9A-F]{8})(\.partial)?$`)

// ParseSegmentName reads a segment file name (optionally ending in
// ".partial") back into its timeline and segment number.
func ParseSegmentName(name string, segSize uint64) (timeline uint32, segNo uint64, partial bool, ok bool) {
	m := segmentRe.FindStringSubmatch(name)
	if m == nil {
		return 0, 0, false, false
	}
	tli, _ := strconv.ParseUint(m[1], 16, 32)
	hi, _ := strconv.ParseUint(m[2], 16, 32)
	lo, _ := strconv.ParseUint(m[3], 16, 32)
	perID := uint64(0x100000000) / segSize
	return uint32(tli), hi*perID + lo, m[4] != "", true
}

// SegmentNo returns the segment that contains lsn.
func SegmentNo(lsn, segSize uint64) uint64 { return lsn / segSize }

var historyRe = regexp.MustCompile(`^[0-9A-F]{8}\.history$`)

// IsHistoryFile reports whether name is a timeline history file.
func IsHistoryFile(name string) bool { return historyRe.MatchString(name) }

// HistoryName is the history file written when a timeline starts.
func HistoryName(timeline uint32) string { return fmt.Sprintf("%08X.history", timeline) }
