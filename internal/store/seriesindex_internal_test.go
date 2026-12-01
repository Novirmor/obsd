package store

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/model"
)

// countingQueryer records the SQL the series index sends.
type countingQueryer struct {
	db *sql.DB
	mu sync.Mutex
	qs []string
}

func (c *countingQueryer) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	c.mu.Lock()
	c.qs = append(c.qs, q)
	c.mu.Unlock()
	return c.db.QueryContext(ctx, q, args...)
}

func (c *countingQueryer) changeFeedReads() (n int) {
	for _, q := range c.qs {
		if strings.Contains(q, "ducklake_table_insertions") {
			n++
		}
	}
	return n
}

// A catalog version that adds no metrics_series or metrics_histograms rows
// (a log flush, a compaction, a foreign commit) must not cost change-feed
// reads, and one that does must still be picked up: with Parquet files and
// with inlined rows, which DuckLake records differently.
func TestSeriesIndexReadsOnlyTablesWithInserts(t *testing.T) {
	for _, inline := range []int{0, 1000} {
		t.Run(map[int]string{0: "parquet", 1000: "inlined"}[inline], func(t *testing.T) {
			cfg, err := config.LoadPreset("small") // as testutil.Config, which imports this package
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
			cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.ducklake")
			cfg.Storage.DataInlineRows = inline
			s, err := Open(t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(t.Context())
			ctx := t.Context()
			snapshot := func() (v int64) {
				t.Helper()
				if err := s.DB.QueryRowContext(ctx, currentSnapshotSQL).Scan(&v); err != nil {
					t.Fatal(err)
				}
				return v
			}
			now := time.Now()
			series := func(b *Batch, name string) {
				ls := model.Labels{{Name: model.MetricName, Value: name}}
				b.Add(MetricsSeries, SeriesRow("t1", Day(now), ls.Hash(), name, ls))
			}
			flush := func(b *Batch) int64 {
				t.Helper()
				if err := s.Append(SignalMetrics, b); err != nil {
					t.Fatal(err)
				}
				if err := s.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				return snapshot()
			}

			start := snapshot()
			hb := Batch{SampleTenant: "t1"}
			series(&hb, "nh")
			hb.Add(MetricsHistograms, HistogramRow("t1", HistogramPoint{
				SeriesID: model.Labels{{Name: model.MetricName, Value: "nh"}}.Hash(), T: now.UnixMilli(),
				Count: 1, PosSpans: []HistogramSpan{}, PosBuckets: []float64{}, NegSpans: []HistogramSpan{},
				NegBuckets: []float64{}, CustomValues: []float64{},
			}))
			withHist := flush(&hb)
			sb := Batch{SampleTenant: "t1"}
			series(&sb, "up")
			seriesOnly := flush(&sb)
			if _, err := s.DB.ExecContext(ctx, "CREATE TABLE lake.zz_noise (x INTEGER)"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.DB.ExecContext(ctx, "INSERT INTO lake.zz_noise VALUES (1)"); err != nil {
				t.Fatal(err)
			}
			noise := snapshot()

			for _, c := range []struct {
				from, to           int64
				wantSeries, wantNH bool
			}{
				{start, withHist, true, true},
				{withHist, seriesOnly, true, false},
				{seriesOnly, noise, false, false},
				{start, noise, true, true},
			} {
				gotSeries, gotNH, err := insertedInto(ctx, s.DB, c.from, c.to)
				if err != nil {
					t.Fatal(err)
				}
				if gotSeries != c.wantSeries || gotNH != c.wantNH {
					t.Errorf("insertedInto(%d, %d) = %v, %v, want %v, %v", c.from, c.to, gotSeries, gotNH, c.wantSeries, c.wantNH)
				}
			}

			// An index behind by commits that touched neither table.
			ix := s.series
			stale := func(upTo int64) {
				ix.mu.Lock()
				ix.upTo, ix.histTenants = upTo, nil
				ix.mu.Unlock()
			}
			q := &countingQueryer{db: s.DB}
			stale(seriesOnly)
			if err := ix.catchUp(ctx, q, noise); err != nil {
				t.Fatal(err)
			}
			if n := q.changeFeedReads(); n != 0 {
				t.Fatalf("catch-up over non-metrics commits read the change feed %d times: %q", n, q.qs)
			}

			// An index behind by the histogram commit learns the name.
			q = &countingQueryer{db: s.DB}
			stale(start)
			if err := ix.catchUp(ctx, q, noise); err != nil {
				t.Fatal(err)
			}
			if got := ix.histogramNames("t1"); !slices.Equal(got, []string{"nh"}) {
				t.Fatalf("histogram names = %v, want [nh]", got)
			}
			if n := q.changeFeedReads(); n != 2 {
				t.Fatalf("change-feed reads = %d, want 2: %q", n, q.qs)
			}
		})
	}
}
