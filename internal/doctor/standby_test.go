package doctor

import (
	"strings"
	"testing"
)

func TestStandbyChecks(t *testing.T) {
	cases := []struct {
		name           string
		version        int
		fullPageWrites string
		passes         bool
		mentionsIncr   bool
	}{
		{"16", 160000, "on", true, false},
		{"17", 170000, "on", true, true},
		{"full_page_writes off", 170000, "off", false, true},
	}
	for _, c := range cases {
		checks := standbyChecks(c.version, c.fullPageWrites)
		if Passed(checks) != c.passes || strings.Contains(checks[0].Detail, "diff/incr") != c.mentionsIncr {
			t.Errorf("%s: %+v", c.name, checks)
		}
	}
}
