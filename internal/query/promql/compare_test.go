package promql_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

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

var t0 = testutil.PromT0

const dataDuration = testutil.PromDataDuration

func genData() []testutil.GenSeries { return testutil.GenPromData() }

func loadPrometheus(t *testing.T, data []testutil.GenSeries) *teststorage.TestStorage {
	ts := teststorage.New(t)
	app := ts.Appender(context.Background())
	for _, s := range data {
		b := labels.NewScratchBuilder(len(s.Ls))
		for _, l := range s.Ls {
			b.Add(l.Name, l.Value)
		}
		b.Sort()
		ls := b.Labels()
		for _, p := range s.Pts {
			v := p.V
			if p.Stale {
				v = math.Float64frombits(value.StaleNaN)
			}
			if _, err := app.Append(0, ls, p.T, v); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := app.Commit(); err != nil {
		t.Fatal(err)
	}
	return ts
}

// loadObs writes the first half of the data, flushes it to the lake and
// keeps the second half in the hot buffer, so queries cross both.
func loadObs(t *testing.T, data []testutil.GenSeries) (*store.Store, *promql.Engine) {
	st := testutil.Store(t, nil)
	stats := &ingest.Stats{}
	w := ingest.NewMetricsWriter(st, nil, 0, stats)
	mid := t0.Add(dataDuration / 2).UnixMilli()
	write := func(first bool) {
		var ss []ingest.Series
		for _, s := range data {
			var pts []ingest.Sample
			for _, p := range s.Pts {
				if (p.T < mid) == first {
					pts = append(pts, p)
				}
			}
			if len(pts) > 0 {
				ss = append(ss, ingest.Series{Labels: append(model.Labels{}, s.Ls...), Samples: pts})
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
	eng := promql.NewEngine(st, promql.Options{Lookback: 5 * time.Minute, Timeout: time.Minute, MaxConcurrent: 4})
	return st, eng
}

var queries = testutil.PromQueries

func toPromLabels(ls labels.Labels) model.Labels {
	var out model.Labels
	ls.Range(func(l labels.Label) { out = append(out, model.Label{Name: l.Name, Value: l.Value}) })
	return out
}

func eq(a, b float64) bool {
	if math.IsNaN(a) || math.IsNaN(b) {
		return math.IsNaN(a) && math.IsNaN(b)
	}
	if a == b {
		return true
	}
	diff := math.Abs(a - b)
	return diff <= 1e-9 || diff <= 1e-6*math.Max(math.Abs(a), math.Abs(b))
}

type seriesMap map[string][]promql.Point

func refMatrix(m promqlref.Matrix) seriesMap {
	out := seriesMap{}
	for _, s := range m {
		k := toPromLabels(s.Metric).String()
		for _, p := range s.Floats {
			out[k] = append(out[k], promql.Point{T: p.T, V: p.F})
		}
	}
	return out
}

func ourMatrix(r *promql.Result) seriesMap {
	out := seriesMap{}
	for _, s := range r.Series {
		out[s.Labels.String()] = append(out[s.Labels.String()], s.Points...)
	}
	for k := range out {
		sort.Slice(out[k], func(i, j int) bool { return out[k][i].T < out[k][j].T })
	}
	return out
}

func diff(want, got seriesMap) string {
	var b strings.Builder
	n := 0
	for k, w := range want {
		g, ok := got[k]
		if !ok {
			fmt.Fprintf(&b, "  missing series %s (%d points)\n", k, len(w))
			n++
			continue
		}
		if len(g) != len(w) {
			fmt.Fprintf(&b, "  %s: %d points, want %d\n", k, len(g), len(w))
			n++
		}
		for i := 0; i < len(w) && i < len(g); i++ {
			if w[i].T != g[i].T || !eq(w[i].V, g[i].V) {
				fmt.Fprintf(&b, "  %s: point %d got (%d, %v) want (%d, %v)\n", k, i, g[i].T, g[i].V, w[i].T, w[i].V)
				n++
				break
			}
		}
		if n > 5 {
			return b.String()
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			fmt.Fprintf(&b, "  unexpected series %s\n", k)
			n++
			if n > 5 {
				break
			}
		}
	}
	return b.String()
}

func TestCompareWithPrometheus(t *testing.T) {
	data := genData()
	ref := loadPrometheus(t, data)
	_, eng := loadObs(t, data)
	refEng := promqlref.NewEngine(promqlref.EngineOpts{
		MaxSamples: 50_000_000, Timeout: time.Minute, LookbackDelta: 5 * time.Minute,
		EnableAtModifier: true, EnableNegativeOffset: true,
		NoStepSubqueryIntervalFn: func(int64) int64 { return 60000 },
	})
	ctx := context.Background()
	start, end, step := t0.Add(10*time.Minute), t0.Add(dataDuration+5*time.Minute), 60*time.Second
	only := os.Getenv("PROMQL_ONLY")
	failed := 0
	for _, q := range queries {
		if only != "" && !strings.Contains(q, only) {
			continue
		}
		// Range query.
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
		var want seriesMap
		switch v := rr.Value.(type) {
		case promqlref.Matrix:
			want = refMatrix(v)
		default:
			t.Fatalf("unexpected ref type %T", v)
		}
		if d := diff(want, ourMatrix(got)); d != "" {
			t.Errorf("RANGE %s:\n%s", q, d)
			if os.Getenv("PROMQL_SQL") != "" {
				t.Log(got.SQL)
			}
			failed++
		}
		// Instant query at a few times.
		for _, at := range []time.Time{t0.Add(37*time.Minute + 7*time.Second), t0.Add(dataDuration - time.Second)} {
			iq, _ := refEng.NewInstantQuery(ctx, ref, nil, q, at)
			ir := iq.Exec(ctx)
			gi, gerr := eng.Instant(ctx, "t1", q, at)
			if ir.Err != nil {
				continue
			}
			if gerr != nil {
				t.Errorf("INSTANT %s: error: %v", q, gerr)
				failed++
				break
			}
			switch v := ir.Value.(type) {
			case promqlref.Vector:
				want := seriesMap{}
				for _, s := range v {
					want[toPromLabels(s.Metric).String()] = []promql.Point{{T: s.T, V: s.F}}
				}
				if d := diff(want, ourMatrix(gi)); d != "" {
					t.Errorf("INSTANT %s @ %s:\n%s", q, at.Format(time.TimeOnly), d)
					failed++
				}
				if strings.HasPrefix(q, "sort") {
					for i := range v {
						// Prometheus' sort is not stable: compare the value order, not tie order.
						if i < len(gi.Series) && !eq(v[i].F, gi.Series[i].Points[0].V) {
							t.Errorf("INSTANT %s: order differs at %d", q, i)
							failed++
							break
						}
					}
				}
			case promqlref.Scalar:
				if gi.Type != promql.TypeScalar || !eq(gi.Scalar.V, v.V) {
					t.Errorf("INSTANT %s: scalar got %+v want %v", q, gi.Scalar, v.V)
					failed++
				}
			}
		}
	}
	t.Logf("%d queries, %d failures", len(queries), failed)
}
