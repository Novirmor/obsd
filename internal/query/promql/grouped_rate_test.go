//go:build duckdb_arrow

package promql_test

import (
	"slices"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/testutil"
	refql "github.com/prometheus/prometheus/promql"
)

// The fast scan can receive Parquet and hot vectors interleaved. Arrange
// reset and stale samples out of time order, and use identical series IDs
// in another tenant to check both sides of the narrow sample projection.
func TestGroupedRateOverlappingGenerations(t *testing.T) {
	for _, mode := range []string{"stream", "off"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "off" {
				t.Setenv("OBSD_DUCKSTREAM", "off")
			}
			testGroupedRateOverlappingGenerations(t)
		})
	}
}

func testGroupedRateOverlappingGenerations(t *testing.T) {
	st := testutil.Store(t, nil)
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	ls := model.Labels{{Name: "__name__", Value: "ordered_total"}, {Name: "job", Value: "api"}}
	values := []float64{1, 2, 3, 0, 1, 2, 3, 4, 0, 1, 2, 3}
	var all []ingest.Sample
	for i, v := range values {
		all = append(all, ingest.Sample{T: t0.Add(time.Duration(i) * time.Minute).UnixMilli(), V: v, Stale: i == 5})
	}
	ref := loadPrometheus(t, []testutil.GenSeries{{Ls: ls, Pts: all}})
	for pass := range 2 {
		var pts []ingest.Sample
		for i, p := range all {
			if i%2 == pass {
				pts = append(pts, p)
			}
		}
		slices.Reverse(pts)
		for _, tenant := range []string{"one", "two"} {
			samples := slices.Clone(pts)
			if tenant == "two" {
				for i := range samples {
					samples[i].V *= 100
				}
			}
			if _, err := w.Write(tenant, []ingest.Series{{Labels: slices.Clone(ls), Samples: samples}}, nil); err != nil {
				t.Fatal(err)
			}
		}
		if pass == 0 {
			if err := st.Flush(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	const expr = `sum by(job)(rate(ordered_total{job="api"}[4m]))`
	re := refql.NewEngine(refql.EngineOpts{MaxSamples: 10000, Timeout: time.Minute})
	end := t0.Add(13 * time.Minute)
	q, err := re.NewRangeQuery(t.Context(), ref, nil, expr, t0, end, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	m, err := q.Exec(t.Context()).Matrix()
	if err != nil {
		t.Fatal(err)
	}
	got, err := promql.NewEngine(st, promql.Options{}).Range(t.Context(), "one", expr, t0, end, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if d := diff(refMatrix(m), ourMatrix(got)); d != "" {
		t.Fatal(d)
	}
}

// Several series interleave across a Parquet generation and a hot one, so
// the scan switches series mid-batch and returns to series it already saw.
func TestGroupedRateInterleavedSeries(t *testing.T) {
	for _, mode := range []string{"stream", "off"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "off" {
				t.Setenv("OBSD_DUCKSTREAM", "off")
			}
			testGroupedRateInterleavedSeries(t)
		})
	}
}

func testGroupedRateInterleavedSeries(t *testing.T) {
	st := testutil.Store(t, nil)
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	jobs := []string{"api", "api", "db"}
	var gens []testutil.GenSeries
	for k, job := range jobs {
		ls := model.Labels{{Name: "__name__", Value: "mixed_total"}, {Name: "inst", Value: string(rune('a' + k))}, {Name: "job", Value: job}}
		var pts []ingest.Sample
		for i := range 16 {
			v := float64((i + k) % 7 * (k + 1)) // resets at different points per series
			pts = append(pts, ingest.Sample{T: t0.Add(time.Duration(i) * time.Minute).UnixMilli(), V: v})
		}
		gens = append(gens, testutil.GenSeries{Ls: ls, Pts: pts})
	}
	ref := loadPrometheus(t, gens)
	for pass := range 2 {
		var batch []ingest.Series
		for _, g := range gens {
			var pts []ingest.Sample
			for i, p := range g.Pts {
				if i%2 == pass {
					pts = append(pts, p)
				}
			}
			batch = append(batch, ingest.Series{Labels: slices.Clone(g.Ls), Samples: pts})
		}
		if _, err := w.Write("one", batch, nil); err != nil {
			t.Fatal(err)
		}
		if pass == 0 {
			if err := st.Flush(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, expr := range []string{`sum by(job)(rate(mixed_total[5m]))`, `sum(rate(mixed_total[3m]))`} {
		re := refql.NewEngine(refql.EngineOpts{MaxSamples: 10000, Timeout: time.Minute})
		end := t0.Add(16 * time.Minute)
		q, err := re.NewRangeQuery(t.Context(), ref, nil, expr, t0, end, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		m, err := q.Exec(t.Context()).Matrix()
		q.Close()
		if err != nil {
			t.Fatal(err)
		}
		got, err := promql.NewEngine(st, promql.Options{}).Range(t.Context(), "one", expr, t0, end, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if d := diff(refMatrix(m), ourMatrix(got)); d != "" {
			t.Fatalf("%s: %s", expr, d)
		}
	}
}
