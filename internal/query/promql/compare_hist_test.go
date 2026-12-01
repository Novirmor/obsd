package promql_test

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/util/teststorage"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func loadPrometheusHist(t *testing.T, data []testutil.GenHistSeries) *teststorage.TestStorage {
	t.Helper()
	ts := teststorage.New(t)
	app := ts.Appender(context.Background())
	for _, s := range data {
		b := labels.NewScratchBuilder(len(s.Ls))
		for _, l := range s.Ls {
			b.Add(l.Name, l.Value)
		}
		b.Sort()
		ls := b.Labels()
		type point struct {
			t     int64
			f     float64
			hist  *histogram.FloatHistogram
			stale bool
		}
		pts := make([]point, 0, len(s.Floats)+len(s.Hists))
		for _, p := range s.Floats {
			v := p.V
			if p.Stale {
				v = math.Float64frombits(value.StaleNaN)
			}
			pts = append(pts, point{t: p.T, f: v, stale: p.Stale})
		}
		for _, p := range s.Hists {
			if p.Stale {
				pts = append(pts, point{t: p.T, f: math.Float64frombits(value.StaleNaN), stale: true})
				continue
			}
			pts = append(pts, point{t: p.T, hist: p.H})
		}
		sort.Slice(pts, func(i, j int) bool { return pts[i].t < pts[j].t })
		for _, p := range pts {
			if p.hist != nil {
				if _, err := app.AppendHistogram(0, ls, p.t, nil, p.hist); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if _, err := app.Append(0, ls, p.t, p.f); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := app.Commit(); err != nil {
		t.Fatal(err)
	}
	return ts
}

// loadObsHist writes the first half, flushes, and keeps the second half hot.
func loadObsHist(t *testing.T, data []testutil.GenHistSeries) (*store.Store, *promql.Engine) {
	st := testutil.Store(t, nil)
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	mid := testutil.PromT0.Add(15 * time.Minute).UnixMilli()
	write := func(first bool) {
		var ss []ingest.Series
		for _, s := range data {
			var floats []ingest.Sample
			for _, p := range s.Floats {
				if (p.T < mid) == first {
					floats = append(floats, p)
				}
			}
			var hists []ingest.HistogramSample
			for _, p := range s.Hists {
				if (p.T < mid) == first {
					hists = append(hists, testutil.IngestHistogram(p))
				}
			}
			if len(floats) > 0 || len(hists) > 0 {
				ss = append(ss, ingest.Series{Labels: append(model.Labels{}, s.Ls...), Samples: floats, Histograms: hists})
			}
		}
		if _, err := w.Write("t1", ss, nil); err != nil {
			t.Fatal(err)
		}
	}
	write(true)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	write(false)
	eng := promql.NewEngine(st, promql.Options{Lookback: 5 * time.Minute, Timeout: time.Minute, MaxConcurrent: 4, MaxSamples: 50_000_000})
	return st, eng
}

type histSample struct {
	T int64
	F float64
	H *histogram.FloatHistogram
}

type histSeriesMap map[string][]histSample

func refHistMatrix(m promqlref.Matrix) histSeriesMap {
	out := histSeriesMap{}
	for _, s := range m {
		k := toPromLabels(s.Metric).String()
		for _, p := range s.Floats {
			out[k] = append(out[k], histSample{T: p.T, F: p.F})
		}
		for _, p := range s.Histograms {
			out[k] = append(out[k], histSample{T: p.T, H: p.H})
		}
		sort.Slice(out[k], func(i, j int) bool { return out[k][i].T < out[k][j].T })
	}
	return out
}

func ourHistMatrix(r *promql.Result) histSeriesMap {
	out := histSeriesMap{}
	for _, s := range r.Series {
		k := s.Labels.String()
		for _, p := range s.Points {
			out[k] = append(out[k], histSample{T: p.T, F: p.V})
		}
		for _, p := range s.Histograms {
			out[k] = append(out[k], histSample{T: p.T, H: p.H})
		}
		sort.Slice(out[k], func(i, j int) bool { return out[k][i].T < out[k][j].T })
	}
	return out
}

func sameHist(a, b *histogram.FloatHistogram) bool {
	if a == nil || b == nil {
		return a == b
	}
	if math.IsNaN(a.Sum) || math.IsNaN(b.Sum) {
		if !(math.IsNaN(a.Sum) && math.IsNaN(b.Sum)) {
			return false
		}
		a = a.Copy()
		b = b.Copy()
		a.Sum, b.Sum = 0, 0
	}
	return a.Equals(b)
}

func diffHist(want, got histSeriesMap) string {
	var b strings.Builder
	n := 0
	report := func(format string, args ...any) {
		fmt.Fprintf(&b, format, args...)
		if n++; n > 5 {
			b.WriteString("  (more)\n")
		}
	}
	for k, w := range want {
		g, ok := got[k]
		if !ok {
			report("  missing series %s (%d points)\n", k, len(w))
			continue
		}
		if len(g) != len(w) {
			report("  %s: %d points, want %d\n", k, len(g), len(w))
		}
		for i := 0; i < len(w) && i < len(g); i++ {
			if w[i].T != g[i].T {
				report("  %s: point %d at %d, want %d\n", k, i, g[i].T, w[i].T)
				break
			}
			if (w[i].H == nil) != (g[i].H == nil) {
				report("  %s: point %d type differs (histogram vs float)\n", k, i)
				break
			}
			if w[i].H != nil {
				if !sameHist(w[i].H, g[i].H) {
					report("  %s: histogram at %d differs:\n   got %v\n  want %v\n", k, w[i].T, g[i].H, w[i].H)
					break
				}
				continue
			}
			if value.IsStaleNaN(w[i].F) != value.IsStaleNaN(g[i].F) || !eq(w[i].F, g[i].F) {
				report("  %s: point %d got %v want %v\n", k, i, g[i].F, w[i].F)
				break
			}
		}
		if n > 5 {
			break
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			report("  unexpected series %s\n", k)
			if n > 5 {
				break
			}
		}
	}
	return b.String()
}

// TestCompareHistogramsWithPrometheus is the native-histogram differential
// test: the same data through obsd's storage and through Prometheus'
// teststorage, evaluated by the same Prometheus engine.
func TestCompareHistogramsWithPrometheus(t *testing.T) {
	data := testutil.GenPromHistData()
	ref := loadPrometheusHist(t, data)
	_, eng := loadObsHist(t, data)
	refEng := promqlref.NewEngine(promqlref.EngineOpts{
		MaxSamples: 50_000_000, Timeout: time.Minute, LookbackDelta: 5 * time.Minute,
		EnableAtModifier: true, EnableNegativeOffset: true,
		NoStepSubqueryIntervalFn: func(int64) int64 { return 60000 },
	})
	ctx := context.Background()
	start := testutil.PromT0.Add(5 * time.Minute)
	end := testutil.PromT0.Add(25 * time.Minute)
	const step = 30 * time.Second
	failed := 0
	for _, q := range testutil.PromHistQueries {
		rq, err := refEng.NewRangeQuery(ctx, ref, nil, q, start, end, step)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		rr := rq.Exec(ctx)
		got, gerr := eng.Range(ctx, "t1", q, start, end, step)
		if rr.Err != nil {
			if gerr == nil {
				t.Logf("NOTE %s: prometheus errored (%v) but we did not", q, rr.Err)
			}
			continue
		}
		if gerr != nil {
			t.Errorf("RANGE %s: error: %v", q, gerr)
			failed++
			continue
		}
		m, ok := rr.Value.(promqlref.Matrix)
		if !ok {
			t.Fatalf("%s: unexpected ref type %T", q, rr.Value)
		}
		if d := diffHist(refHistMatrix(m), ourHistMatrix(got)); d != "" {
			t.Errorf("RANGE %s:\n%s", q, d)
			failed++
		}
	}
	t.Logf("%d histogram queries, %d failures", len(testutil.PromHistQueries), failed)
}
