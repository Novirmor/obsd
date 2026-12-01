package promql_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/testutil"
)

// Fuzz targets for query -> SQL: user text (label values, regexes, whole
// queries) reaches DuckDB only as literals, so no input may produce SQL
// DuckDB cannot parse, and an equality matcher returns exactly the series
// carrying that value. task test:fuzz runs them (L4).

// Label values stored in the fuzz dataset; also the fuzz seeds.
var fuzzJobs = []string{"api", "it's", `a"b`, `back\slash`, "zażółć", "%_", "x) OR 1=1 --", ""}

var fuzzT0 = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

// fuzzEngine opens a store with the fuzz dataset. Call it from the fuzz
// target, outside f.Fuzz: the store lives until the target ends.
func fuzzEngine(f *testing.F) *promql.Engine {
	st := testutil.Store(f, nil)
	{
		w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
		var ss []ingest.Series
		for i, job := range fuzzJobs {
			ls := model.Labels{{Name: "__name__", Value: "fuzz_total"}, {Name: "job", Value: job}, {Name: "i", Value: strconv.Itoa(i)}}
			var pts []ingest.Sample
			for m := range 30 {
				pts = append(pts, ingest.Sample{T: fuzzT0.Add(time.Duration(m) * time.Minute).UnixMilli(), V: float64(m * (i + 1))})
			}
			ss = append(ss, ingest.Series{Labels: ls, Samples: pts})
		}
		if _, err := w.Write("t1", ss, nil); err != nil {
			f.Fatal(err)
		}
	}
	return promql.NewEngine(st, promql.Options{Lookback: 5 * time.Minute, Timeout: 10 * time.Second, MaxConcurrent: 1, MaxSamples: 1_000_000})
}

// sqlBroken reports an error that means obsd generated SQL DuckDB cannot
// parse: user text escaped its literal, or the compiler emitted bad SQL.
func sqlBroken(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "Parser Error") || strings.Contains(s, "syntax error")
}

func FuzzPromQLLabelValue(f *testing.F) {
	for _, j := range fuzzJobs {
		f.Add(j, uint8(0))
		f.Add(j, uint8(2))
	}
	f.Add(".*", uint8(2))
	f.Add("(?i)API", uint8(2))
	eng := fuzzEngine(f)
	f.Fuzz(func(t *testing.T, value string, op uint8) {
		if !utf8.ValidString(value) {
			return // PromQL strings are UTF-8
		}
		ops := []string{"=", "!=", "=~", "!~"}
		o := ops[int(op)%len(ops)]
		q := "fuzz_total{job" + o + strconv.Quote(value) + "}"
		ctx := context.Background()
		res, err := eng.Instant(ctx, "t1", q, fuzzT0.Add(10*time.Minute))
		if sqlBroken(err) {
			t.Fatalf("%s: generated SQL does not parse: %v", q, err)
		}
		if err == nil && o == "=" {
			for _, s := range res.Series {
				if got := s.Labels.Get("job"); got != value {
					t.Fatalf("%s returned job=%q", q, got)
				}
			}
			want := 0
			for _, j := range fuzzJobs {
				if j == value && value != "" {
					want++
				}
			}
			if value != "" && len(res.Series) != want {
				t.Fatalf("%s returned %d series, want %d", q, len(res.Series), want)
			}
		}
		for _, wrap := range []string{"sum by (job) (rate(%s[5m]))", "label_replace(%s, \"dst\", \"$1\", \"job\", \"(.*)\")", "count_values(\"v\", %s)"} {
			_, err := eng.Range(ctx, "t1", strings.Replace(wrap, "%s", q, 1), fuzzT0, fuzzT0.Add(20*time.Minute), time.Minute)
			if sqlBroken(err) {
				t.Fatalf("%s: generated SQL does not parse: %v", wrap, err)
			}
		}
	})
}

// FuzzPromQLQuery runs any text the PromQL parser accepts; unsupported or
// invalid queries fail with an error, never with SQL DuckDB cannot parse.
func FuzzPromQLQuery(f *testing.F) {
	for _, q := range append(append([]string{}, testutil.PromQueries...), "fuzz_total", `topk(2, fuzz_total{job!=""})`, `fuzz_total offset 5m @ 1772323200`) {
		f.Add(q)
	}
	eng := fuzzEngine(f)
	f.Fuzz(func(t *testing.T, q string) {
		if _, err := eng.Parse(q); err != nil {
			return
		}
		_, err := eng.Range(context.Background(), "t1", q, fuzzT0, fuzzT0.Add(20*time.Minute), 2*time.Minute)
		if sqlBroken(err) {
			t.Fatalf("%q: generated SQL does not parse: %v", q, err)
		}
	})
}
