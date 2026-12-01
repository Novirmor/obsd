package promql_test

import (
	"testing"
	"time"

	refql "github.com/prometheus/prometheus/promql"
)

// Exercise label resolution on the fast path, including series present in the
// daily index that have no non-stale samples in the actual query window.
func TestFilteredRangeAgainstPrometheus(t *testing.T) {
	data := genData()
	ref := loadPrometheus(t, data)
	_, eng := loadObs(t, data)
	re := refql.NewEngine(refql.EngineOpts{MaxSamples: 1_000_000, Timeout: time.Minute})
	const step = time.Minute
	for _, tc := range []struct {
		query string
		start time.Duration
		empty bool
	}{
		{`sum by (method) (rate(demo_requests_total{job="api"}[5m]))`, 58 * time.Minute, false},
		{`sum by (job) (rate(demo_requests_total[5m]))`, 34 * time.Minute, false},      // reset enters/leaves the window
		{`sum(rate(demo_temperature[2m]))`, 50 * time.Minute, false},                   // NaNs and scrape gaps
		{`sum by (missing) (rate(demo_items{kind="b"}[2m]))`, 89 * time.Minute, false}, // stale tail
		{`sum by (job) (rate(demo_items{kind="a"}[15s]))`, 50 * time.Minute, true},     // left boundary is exclusive
		{`increase(demo_requests_total{job!="api",method=~"G.*",status!~"5..",missing=""}[5m])`, 58 * time.Minute, false},
		{`rate({__name__=~"demo_requests_.+",job=~"api|worker",status="200"}[5m] offset 1m)`, 58 * time.Minute, false},
		{`rate({__name__=~"demo_requests_.*",missing!=""}[5m])`, 58 * time.Minute, true},
		{`rate(demo_items{kind="a"}[5m])`, 5 * time.Minute, true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			start := t0.Add(tc.start)
			end := start.Add(5 * step)
			q, err := re.NewRangeQuery(t.Context(), ref, nil, tc.query, start, end, step)
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			m, err := q.Exec(t.Context()).Matrix()
			if err != nil {
				t.Fatal(err)
			}
			if (len(m) == 0) != tc.empty {
				t.Fatalf("unexpected reference fixture: %d series", len(m))
			}
			got, err := eng.Range(t.Context(), "t1", tc.query, start, end, step)
			if err != nil {
				t.Fatal(err)
			}
			if d := diff(refMatrix(m), ourMatrix(got)); d != "" {
				t.Fatal(d)
			}
		})
	}
}
