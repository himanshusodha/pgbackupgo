package repo

import (
	"slices"
	"testing"
	"time"
)

func TestPlanRetentionByAge(t *testing.T) {
	now := time.Date(2027, 3, 1, 0, 0, 0, 0, time.UTC)
	mk := func(id string, typ BackupType, parent string, daysAgo int) Backup {
		at := now.Add(-time.Duration(daysAgo) * 24 * time.Hour)
		return Backup{ID: id, Type: typ, Parent: parent, StartTime: at, StopTime: at,
			StartLSN: "0/1000000", SegmentSize: seg16MB}
	}
	backups := []Backup{
		mk("a", Full, "", 60),
		mk("b", Full, "", 45),
		mk("b1", Incremental, "b", 40),
		mk("c", Full, "", 20),
		mk("d", Full, "", 5),
	}
	cases := []struct {
		name    string
		backups []Backup
		policy  Policy
		deleted []string
	}{
		{"unlimited", backups, Policy{}, nil},
		// 30 days ago, the newest finished backup was b1: its chain must stay.
		{"window keeps the anchor chain", backups, Policy{KeepDays: 30}, []string{"a"}},
		{"short window", backups, Policy{KeepDays: 10}, []string{"a", "b", "b1"}},
		{"window older than everything", backups, Policy{KeepDays: 90}, nil},
		{"last full survives any age", backups[:1], Policy{KeepDays: 1}, nil},
		{"only the newest is left", backups, Policy{KeepDays: 1}, []string{"a", "b", "b1", "c"}},
		{"either rule keeps", backups, Policy{KeepDays: 10, KeepFull: 3}, []string{"a"}},
		{"days keep more than count", backups, Policy{KeepDays: 30, KeepFull: 1}, []string{"a"}},
		// A recent incremental keeps its old full.
		{"chain with a recent backup", []Backup{mk("a", Full, "", 60), mk("a1", Incremental, "a", 2), mk("z", Full, "", 1)},
			Policy{KeepDays: 30}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var got []string
			for _, b := range PlanRetention(c.backups, nil, c.policy, now).Delete {
				got = append(got, b.ID)
			}
			if !slices.Equal(got, c.deleted) {
				t.Errorf("deleted %v, want %v", got, c.deleted)
			}
		})
	}
}
