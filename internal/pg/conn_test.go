package pg

import "testing"

// Everything that needs a live server is covered by test/integration.

func TestParseSize(t *testing.T) {
	cases := map[string]uint64{
		"16MB":   16 << 20,
		"1GB":    1 << 30,
		"8192kB": 8192 << 10,
		"64":     64,
		"10B":    10,
	}
	for in, want := range cases {
		got, err := ParseSize(in)
		if err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "MB", "sixteen"} {
		if _, err := ParseSize(bad); err == nil {
			t.Errorf("ParseSize(%q) should fail", bad)
		}
	}
}

func TestShowRejectsInjection(t *testing.T) {
	if _, err := Show(t.Context(), nil, "wal_level; DROP TABLE x"); err == nil {
		t.Fatal("Show must reject setting names that aren't plain identifiers")
	}
}
