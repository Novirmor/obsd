package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
)

// A flush ranks the series and sorts by the rank. The file must still be in
// SortBy order, keep two tenants with the same series id apart, and keep the
// samples of a series that has no metrics_series row.
func TestMetricFlushKeepsSortOrderAndEveryRow(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	const series, steps = 60, 50
	for _, tenant := range []string{"t2", "t1"} {
		b := Batch{SampleTenant: tenant}
		for i := range series {
			// Ids run against the names, so sorting by id alone fails.
			name, id := fmt.Sprintf("m_%02d", i/3), uint64(series-i)
			if i%20 != 0 {
				ls := model.Labels{{Name: model.MetricName, Value: name}, {Name: "i", Value: fmt.Sprint(i)}}
				b.Add(MetricsSeries, SeriesRow(tenant, base, id, name, ls))
			}
			b.Add(MetricsHistograms, HistogramRow(tenant, HistogramPoint{SeriesID: id, T: base.UnixMilli(), Count: 1}))
		}
		for step := range steps {
			for i := range series {
				at := base.Add(time.Duration(steps-step) * time.Second).UnixMilli()
				b.Samples = append(b.Samples, MetricPoint{SeriesID: uint64(i + 1), T: at, V: float64(step)})
			}
		}
		if err := st.Append(SignalMetrics, &b); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	for table, want := range map[string]int{"metrics_samples": 2 * series * steps, "metrics_histograms": 2 * series} {
		var rows, unnamed, misplaced int
		q := fmt.Sprintf(`SELECT count(*), count(*) FILTER (metric_name IS NULL), count(*) FILTER (written <> sorted) FROM (
			SELECT metric_name, row_number() OVER (PARTITION BY tenant_id ORDER BY rowid) AS written,
				row_number() OVER (PARTITION BY tenant_id ORDER BY metric_name, series_id, ts) AS sorted
			FROM lake.%s)`, table)
		if err := st.DB.QueryRowContext(ctx, q).Scan(&rows, &unnamed, &misplaced); err != nil {
			t.Fatal(err)
		}
		if rows != want || unnamed != want/20 || misplaced != 0 {
			t.Errorf("%s: %d rows (want %d), %d without a name (want %d), %d out of order", table, rows, want, unnamed, want/20, misplaced)
		}
	}
}
