package store_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func matchIDs(t *testing.T, s *store.Store, tenant, metric string, dayLo, dayHi int64, keep func(model.Labels) bool) []uint64 {
	t.Helper()
	sn, err := s.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	if keep == nil {
		keep = func(model.Labels) bool { return true }
	}
	refs, ok, err := sn.MatchSeries(t.Context(), tenant, metric, dayLo, dayHi, keep)
	if err != nil || !ok {
		t.Fatalf("match: ok=%v err=%v", ok, err)
	}
	var ids []uint64
	for _, r := range refs {
		ids = append(ids, r.ID)
	}
	slices.Sort(ids)
	return ids
}

func epochDay(t time.Time) int64 { return t.UTC().Unix() / 86400 }

// The index must see hot rows, flushed rows, rows written by another writer
// straight into the lake, and the lake again after a restart.
func TestSeriesIndexSources(t *testing.T) {
	cfg := testutil.Config(t)
	open := func() *store.Store {
		s, err := store.Open(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	now := time.Now().UTC()
	today := epochDay(now)
	series := func(name, job string) model.Labels {
		return model.Labels{{Name: "__name__", Value: name}, {Name: "job", Value: job}}
	}
	write := func(tenant string, day time.Time, ls model.Labels) uint64 {
		var b store.Batch
		b.Add(store.MetricsSeries, store.SeriesRow(tenant, store.Day(day), ls.Hash(), ls.Get("__name__"), ls))
		if err := s.Append(store.SignalMetrics, &b); err != nil {
			t.Fatal(err)
		}
		return ls.Hash()
	}
	sorted := func(ids ...uint64) []uint64 { slices.Sort(ids); return ids }

	hot := write("t1", now, series("up", "api"))
	other := write("t2", now, series("up", "api"))
	if got := matchIDs(t, s, "t1", "up", today, today, nil); !slices.Equal(got, []uint64{hot}) {
		t.Fatalf("hot only: %v", got)
	}
	if got := matchIDs(t, s, "t2", "", today, today, nil); !slices.Equal(got, []uint64{other}) {
		t.Fatalf("tenant isolation: %v", got)
	}
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	old := write("t1", now.AddDate(0, 0, -3), series("up", "db"))
	if got := matchIDs(t, s, "t1", "up", today, today, nil); !slices.Equal(got, []uint64{hot}) {
		t.Fatalf("after flush, day range excludes the old series: %v", got)
	}
	if got := matchIDs(t, s, "t1", "up", today-3, today, nil); !slices.Equal(got, sorted(hot, old)) {
		t.Fatalf("wide day range: %v", got)
	}
	keepDB := func(ls model.Labels) bool { return ls.Get("job") == "db" }
	if got := matchIDs(t, s, "t1", "up", today-3, today, keepDB); !slices.Equal(got, []uint64{old}) {
		t.Fatalf("matcher: %v", got)
	}

	// Another writer (a second ingester) commits
	// series rows straight to the lake: the next reader must see them.
	foreign := series("up", "foreign")
	if _, err := s.DB.ExecContext(t.Context(), fmt.Sprintf(`INSERT INTO lake.metrics_series VALUES ('t1', current_date, %d::UBIGINT, 'up', MAP {'__name__': 'up', 'job': 'foreign'})`, foreign.Hash())); err != nil {
		t.Fatal(err)
	}
	if got := matchIDs(t, s, "t1", "up", today-3, today+1, nil); !slices.Equal(got, sorted(hot, old, foreign.Hash())) {
		t.Fatalf("foreign commit: %v", got)
	}

	// A foreign commit before a flush, with no reader in between: the flush
	// cannot advance the index locally and must use the change feed.
	foreign2 := series("up", "foreign2")
	if _, err := s.DB.ExecContext(t.Context(), fmt.Sprintf(`INSERT INTO lake.metrics_series VALUES ('t1', current_date, %d::UBIGINT, 'up', MAP {'__name__': 'up', 'job': 'foreign2'})`, foreign2.Hash())); err != nil {
		t.Fatal(err)
	}
	late := write("t1", now, series("up", "late"))
	if err := s.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	all := sorted(hot, old, foreign.Hash(), foreign2.Hash(), late)
	if got := matchIDs(t, s, "t1", "up", today-3, today+1, nil); !slices.Equal(got, all) {
		t.Fatalf("foreign commit before a flush: %v", got)
	}

	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.Close(t.Context())
	if got := matchIDs(t, s, "t1", "up", today-3, today+1, nil); !slices.Equal(got, all) {
		t.Fatalf("after restart: %v", got)
	}
	var refs []store.SeriesRef
	sn, _ := s.Acquire(t.Context())
	refs, _, _ = sn.MatchSeries(t.Context(), "t1", "up", today, today, keepDB)
	sn.Release()
	if len(refs) != 0 {
		t.Fatalf("old series outside the day range after restart: %v", refs)
	}
}
