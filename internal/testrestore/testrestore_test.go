package testrestore

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/himanshusodha/pgbackupgo/internal/pgserver"
)

// Leftovers of a killed run are removed; other files are not.
func TestSweep(t *testing.T) {
	parent := t.TempDir()
	leftover := dirPrefix("shop") + "1"
	for _, d := range []string{leftover + "/data", dirPrefix("shop-eu") + "1", "unrelated"} {
		os.MkdirAll(filepath.Join(parent, d), 0o700)
	}
	if err := sweep(pgserver.Tools{}, parent, "shop"); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(parent)
	if len(entries) != 2 {
		t.Fatalf("left: %v", entries)
	}
	for _, e := range entries {
		if e.Name() == leftover {
			t.Fatal("leftover not removed")
		}
	}
}
