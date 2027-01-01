package pg

import "testing"

func TestSlotUsage(t *testing.T) {
	cases := []struct {
		name     string
		slot     Slot
		position uint64
		want     SlotUsage
	}{
		{"no slot", Slot{}, 100, SlotUsage{}},
		{"holding", Slot{Exists: true, RestartLSN: 40}, 100, SlotUsage{Exists: true, Held: 60}},
		{"caught up", Slot{Exists: true, RestartLSN: 100}, 100, SlotUsage{Exists: true}},
		{"standby replaying behind", Slot{Exists: true, RestartLSN: 120}, 100, SlotUsage{Exists: true}},
		{"given up by the server", Slot{Exists: true}, 100, SlotUsage{Exists: true, Lost: true}},
	}
	for _, c := range cases {
		if got := usage(c.slot, c.position); got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
}
