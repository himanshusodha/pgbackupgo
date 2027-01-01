package wal

import (
	"context"
	"testing"
)

// A quiet server must not cost an upload every partial_flush: with nothing
// new, flushPartial returns without touching the repository or the server.
func TestFlushPartialSkipsUnchanged(t *testing.T) {
	const seg = 16 << 20
	// No repository and no connection: any upload would panic.
	st := &streamState{buf: newSegmentBuffer(1, seg, seg), flushed: seg}
	for range 3 {
		if err := st.flushPartial(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
