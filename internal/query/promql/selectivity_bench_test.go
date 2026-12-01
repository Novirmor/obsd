//go:build duckdb_arrow

package promql_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// BenchmarkGroupedRateForeignSeries: a grouped rate over 200 series while
// other series of the same metric, or of other metrics, fill the same
// time range in the lake. A selective scan stays flat as foreign grows.
func BenchmarkGroupedRateForeignSeries(b *testing.B) {
	for _, c := range []struct {
		name    string
		foreign int
		metric  string
	}{
		{"alone", 0, ""},
		{"same-metric-3000", 3000, "replay_total"},
		{"other-metric-3000", 3000, "other_total"},
	} {
		b.Run(c.name, func(b *testing.B) {
			st := testutil.Store(b, nil)
			writeSeries(b, st, "replay_total", "small", 200)
			if c.foreign > 0 {
				writeSeries(b, st, c.metric, "other", c.foreign)
			}
			e := promql.NewEngine(st, promql.Options{})
			b.ResetTimer()
			for b.Loop() {
				if _, err := e.Range(b.Context(), "t", `sum by (group) (rate(replay_total{job="small"}[5m]))`, t0.Add(5*time.Minute), t0.Add(511*time.Second), 15*time.Second); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// writeSeries writes n series of 2,048 samples at 250 ms steps from t0
// and flushes them to the lake.
func writeSeries(tb testing.TB, st *store.Store, metric, job string, n int) {
	tb.Helper()
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	for step := 0; step < 2048; step += 64 {
		ss := make([]ingest.Series, 0, n)
		for i := 0; i < n; i++ {
			ls := model.Labels{{Name: "__name__", Value: metric}, {Name: "group", Value: fmt.Sprint(i % 4)}, {Name: "job", Value: job}, {Name: "series", Value: fmt.Sprint(i)}}
			pts := make([]ingest.Sample, 0, 64)
			for k := step; k < step+64; k++ {
				pts = append(pts, ingest.Sample{T: t0.Add(time.Duration(k) * 250 * time.Millisecond).UnixMilli(), V: float64(k)})
			}
			ss = append(ss, ingest.Series{Labels: ls, Samples: pts})
		}
		if _, err := w.Write("t", ss, nil); err != nil {
			tb.Fatal(err)
		}
	}
	if err := st.Flush(tb.Context()); err != nil {
		tb.Fatal(err)
	}
}

// BenchmarkGroupedRateLarge: the large-corpus shape, 2,200 series × 2,048
// samples, all selected; reports the Go memory the scan buffers.
func BenchmarkGroupedRateLarge(b *testing.B) {
	st := testutil.Store(b, nil)
	writeSeries(b, st, "replay_total", "large", 2200)
	e := promql.NewEngine(st, promql.Options{})
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := e.Range(b.Context(), "t", `sum by (group) (rate(replay_total{job="large"}[5m]))`, t0.Add(5*time.Minute), t0.Add(511*time.Second), 15*time.Second); err != nil {
			b.Fatal(err)
		}
	}
}
