package store

import (
	"errors"
	"math"
	"testing"
)

func TestDiskGuard(t *testing.T) {
	free := map[string]uint64{"/wal": 100, "/data": 1000}
	g := &diskGuard{paths: []string{"/wal", "/data", "/gone"}, min: -1, stat: func(p string) (uint64, uint64, error) {
		if p == "/gone" {
			return 0, 0, errors.New("no such volume")
		}
		return free[p], 1000, nil
	}}
	for _, step := range []struct {
		wal          uint64
		low, changed bool
	}{
		{100, false, false},
		{50, false, false},
		{49, true, true},
		{0, true, false},
		{54, true, false},
		{55, false, true},
		{51, false, false},
	} {
		free["/wal"] = step.wal
		spaces, changed := g.check()
		if g.low.Load() != step.low || changed != step.changed || len(spaces) != 2 || spaces[0].Free != step.wal || spaces[0].Min != 50 {
			t.Errorf("%d free: low %v, changed %v, %+v", step.wal, g.low.Load(), changed, spaces)
		}
	}
	if got := g.minFree(math.MaxInt64); got != 1<<30 {
		t.Errorf("a large volume keeps %d free, want 1 GiB", got)
	}
	g.min = 0
	free["/wal"] = 0
	if g.check(); g.low.Load() {
		t.Error("0 must turn the guard off")
	}
}

// A refused write is not stored, a retry after space came back is.
func TestDiskLowRefusesWrites(t *testing.T) {
	s := openTestStore(t)
	if spaces, low := s.Disks(); len(spaces) == 0 || low || spaces[0].Size == 0 {
		t.Fatalf("disks %+v, low %v", spaces, low)
	}
	if err := appendSample(t, s, 1); err != nil {
		t.Fatal(err)
	}
	s.disk.low.Store(true)
	if err := appendSample(t, s, 2); !errors.Is(err, ErrDiskLow) {
		t.Fatalf("got %v, want ErrDiskLow", err)
	}
	s.disk.low.Store(false)
	if err := appendSample(t, s, 2); err != nil {
		t.Fatal(err)
	}
	if n := s.HotRows()[SignalMetrics]; n == 0 {
		t.Fatal("no rows")
	}
}
