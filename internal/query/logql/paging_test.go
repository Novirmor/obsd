package logql_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/push"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// appendJSONLines stores n lines of one stream, numbered from first; at gives
// the time of each.
func appendJSONLines(t testing.TB, st *store.Store, first, n int, at func(i int) time.Time) {
	t.Helper()
	s := push.Stream{Labels: `{app="api"}`}
	for i := first; i < first+n; i++ {
		s.Entries = append(s.Entries, push.Entry{Timestamp: at(i), Line: fmt.Sprintf(`{"n":"%06d","kind":"k%d"}`, i, i%1000)})
	}
	b, _, err := ingest.NewLogsConverter(nil).ConvertLoki("t1", &push.PushRequest{Streams: []push.Stream{s}})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Append(store.SignalLogs, b); err != nil {
		t.Fatal(err)
	}
}

// A filter that SQL cannot apply makes the scan read page after page. Lines
// come back once each and in order, also when many share one time and a page
// ends between them, and at both edges of the range.
func TestDeepLogPaging(t *testing.T) {
	st := testutil.Store(t, nil)
	ctx := context.Background()
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	const lines = 9000
	// Runs of 1 to 2500 lines at one time; a page has 1000 lines or more.
	runs := []int{1, 700, 299, 1, 2500, 1000, 3, 1996, 2499, 1}
	var times []time.Time
	for i, n := range runs {
		for range n {
			times = append(times, base.Add(time.Duration(i)*time.Second))
		}
	}
	if len(times) != lines {
		t.Fatalf("%d times", len(times))
	}
	at := func(i int) time.Time { return times[i] }
	appendJSONLines(t, st, 0, lines/2, at)
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	appendJSONLines(t, st, lines/2, lines-lines/2, at) // half in the lake, half hot
	eng := logql.NewEngine(st, logql.Options{MaxLines: 100000})

	for _, forward := range []bool{true, false} {
		for _, c := range []struct {
			query string
			limit int
			want  []int
		}{
			{`{app="api"} | json | kind="k7"`, 100, []int{7, 1007, 2007, 3007, 4007, 5007, 6007, 7007, 8007}},
			{`{app="api"} | json | n=~"00000.|00899."`, 100, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 8990, 8991, 8992, 8993, 8994, 8995, 8996, 8997, 8998, 8999}},
			{`{app="api"} | json`, lines, nil}, // every line
		} {
			res, err := eng.Query(ctx, "t1", logql.Request{Query: c.query, Start: base, End: base.Add(time.Minute), Limit: c.limit, Forward: forward})
			if err != nil {
				t.Fatal(err)
			}
			var got []int
			seenAt := map[int]time.Time{}
			for _, s := range res.Streams {
				for _, e := range s.Entries {
					var n, k int
					if _, err := fmt.Sscanf(e.Line, `{"n":"%06d","kind":"k%d"}`, &n, &k); err != nil {
						t.Fatal(err)
					}
					got = append(got, n)
					seenAt[n] = time.Unix(0, e.Ts)
				}
			}
			slices.Sort(got)
			want := c.want
			if want == nil {
				for i := range lines {
					want = append(want, i)
				}
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s forward=%v: %d lines, want %d, each once", c.query, forward, len(got), len(want))
			}
			for n, ts := range seenAt {
				if !ts.Equal(times[n]) {
					t.Fatalf("line %d at %v, want %v", n, ts, times[n])
				}
			}
		}
	}

	// A limit in the middle takes the lines nearest to the start of the scan.
	res, err := eng.Query(ctx, "t1", logql.Request{Query: `{app="api"} | json | kind="k7"`, Start: base, End: base.Add(time.Minute), Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, s := range res.Streams {
		for _, e := range s.Entries {
			total++
			if e.Ts < times[7007].UnixNano() {
				t.Errorf("backward with a limit returned %s", e.Line)
			}
		}
	}
	if total != 2 {
		t.Errorf("%d lines, want 2", total)
	}
}

// BenchmarkDeepLogPaging finds a few lines among 300,000 with a filter that
// only the pipeline can apply, and counts them in a metric query.
func BenchmarkDeepLogPaging(b *testing.B) {
	st := testutil.Store(b, nil)
	ctx := context.Background()
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	const lines, part = 300_000, 50_000
	for i := 0; i < lines; i += part {
		appendJSONLines(b, st, i, part, func(i int) time.Time { return base.Add(time.Duration(i) * 10 * time.Millisecond) })
		if err := st.Flush(ctx); err != nil {
			b.Fatal(err)
		}
	}
	eng := logql.NewEngine(st, logql.Options{MaxLines: 5000, MaxMetricLines: 1_000_000})
	end := base.Add(lines * 10 * time.Millisecond)
	for name, r := range map[string]logql.Request{
		"rare-line":    {Query: `{app="api"} | json | n="000007"`, Start: base, End: end, Limit: 1000},
		"metric-query": {Query: `sum(count_over_time({app="api"} | json | kind="k7" [2h]))`, Instant: true, Start: end, End: end},
	} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				if _, err := eng.Query(ctx, "t1", r); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
