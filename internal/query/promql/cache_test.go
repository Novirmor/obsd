//go:build duckdb_arrow

package promql_test

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/testutil"
)

func TestResultsCacheMatchesUncached(t *testing.T) {
	for _, backend := range []string{"local", "redis"} {
		t.Run(backend, func(t *testing.T) { testResultsCacheMatchesUncached(t, backend) })
	}
}

func testResultsCacheMatchesUncached(t *testing.T, backend string) {
	st := testutil.Store(t, nil)
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	write := func(job string, series, from, to int, scale float64, shift time.Duration) {
		var ss []ingest.Series
		for i := 0; i < series; i++ {
			ls := model.Labels{{Name: "__name__", Value: "req_total"}, {Name: "group", Value: fmt.Sprint(i % 2)}, {Name: "job", Value: job}, {Name: "series", Value: fmt.Sprint(i)}}
			var pts []ingest.Sample
			for k := from; k < to; k++ {
				pts = append(pts, ingest.Sample{T: t0.Add(time.Duration(k)*15*time.Second + shift).UnixMilli(), V: scale * float64(k*(i+1))})
			}
			ss = append(ss, ingest.Series{Labels: ls, Samples: pts})
		}
		if _, err := w.Write("t", ss, nil); err != nil {
			t.Fatal(err)
		}
	}
	write("small", 4, 0, 200, 1, 0)
	write("other", 4, 0, 200, 1, 0)
	if err := st.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	cached := promql.NewEngine(st, promql.Options{})
	enable := cached.EnableResultsCache
	if backend == "redis" {
		mr := miniredis.RunT(t)
		enable = func() error { return cached.EnableSharedResultsCache(redis.NewClient(&redis.Options{Addr: mr.Addr()})) }
	}
	if err := enable(); err != nil {
		t.Fatal(err)
	}
	plain := promql.NewEngine(st, promql.Options{})
	exprs := []string{
		`sum by (group) (rate(req_total{job="small"}[2m]))`,
		`req_total{job="small"}`,
		`rate(req_total{job="small"}[1m]) / ignoring(job) group_left rate(req_total{job="other"}[1m])`,
		`max_over_time(rate(req_total{job="small"}[1m])[5m:30s])`,
		`sum(req_total{job="small"} offset 2m)`,
		`req_total{job="small"} @ start()`,
	}
	step := 30 * time.Second
	check := func(stage string, shift int) {
		t.Helper()
		start := t0.Add(5*time.Minute + time.Duration(shift)*step)
		end := start.Add(30 * time.Minute)
		for _, q := range exprs {
			got, err := cached.Range(t.Context(), "t", q, start, end, step)
			if err != nil {
				t.Fatalf("%s %s: %v", stage, q, err)
			}
			want, err := plain.Range(t.Context(), "t", q, start, end, step)
			if err != nil {
				t.Fatal(err)
			}
			if d := diffResults(got, want); d != "" {
				t.Fatalf("%s, %s: %s", stage, q, d)
			}
		}
	}
	hits := func() int64 { h, p, _ := cached.CacheStats(); return h + p }
	check("cold", 0)
	before := hits()
	check("repeat", 0)
	if hits() == before {
		t.Fatal("repeat did not hit the cache")
	}
	check("shifted forward", 3)
	// A late write to series no query selects alone keeps entries valid...
	before = hits()
	write("unrelated", 2, 0, 200, 1, 0)
	check("after unrelated late write", 3)
	if hits() == before {
		t.Fatal("unrelated late write invalidated the cache")
	}
	// ...one to a selected series, or a new series matching a selector,
	// must not be served stale.
	write("small", 1, 50, 120, 7, 7*time.Second) // between existing samples
	check("after late write to a selected series", 3)
	ls := model.Labels{{Name: "__name__", Value: "req_total"}, {Name: "group", Value: "9"}, {Name: "job", Value: "small"}, {Name: "series", Value: "new"}}
	if _, err := w.Write("t", []ingest.Series{{Labels: ls, Samples: []ingest.Sample{{T: t0.Add(20 * time.Minute).UnixMilli(), V: 1}, {T: t0.Add(21 * time.Minute).UnixMilli(), V: 5}}}}, nil); err != nil {
		t.Fatal(err)
	}
	check("after a new matching series", 3)
	if err := st.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	check("after flush", 4)
}

func diffResults(got, want *promql.Result) string {
	if got.Type != want.Type || len(got.Series) != len(want.Series) {
		return fmt.Sprintf("type %s/%s, %d/%d series", got.Type, want.Type, len(got.Series), len(want.Series))
	}
	for i := range got.Series {
		g, w := got.Series[i], want.Series[i]
		if g.Labels.String() != w.Labels.String() || len(g.Points) != len(w.Points) {
			return fmt.Sprintf("series %d: %s (%d points) vs %s (%d points)", i, g.Labels, len(g.Points), w.Labels, len(w.Points))
		}
		for j := range g.Points {
			a, b := g.Points[j], w.Points[j]
			if a.T != b.T || (a.V != b.V && !(math.IsNaN(a.V) && math.IsNaN(b.V)) && math.Abs(a.V-b.V) > 1e-9*math.Abs(b.V)) {
				return fmt.Sprintf("series %s point %d: %v vs %v", g.Labels, j, a, b)
			}
		}
	}
	return ""
}
