package logql_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/grafana/loki/pkg/push"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// Lines and label values stored in the LogQL fuzz dataset; also seeds.
var fuzzLines = []string{"GET /api ok", "it's broken", `say "hi"`, `C:\path`, "zażółć gęślą", "100%_done", "x' OR '1'='1"}

var fuzzLogT0 = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

func fuzzLogEngine(f *testing.F) *logql.Engine {
	st := testutil.Store(f, nil)
	var req push.PushRequest
	for i, app := range []string{"api", "it's", `q"t`} {
		s := push.Stream{Labels: `{app=` + strconv.Quote(app) + `}`}
		for j, line := range fuzzLines {
			s.Entries = append(s.Entries, push.Entry{Timestamp: fuzzLogT0.Add(time.Duration(i*len(fuzzLines)+j) * time.Second), Line: line})
		}
		req.Streams = append(req.Streams, s)
	}
	b, _, err := ingest.NewLogsConverter(nil).ConvertLoki("t1", &req)
	if err != nil {
		f.Fatal(err)
	}
	if err := st.Append(store.SignalLogs, b); err != nil {
		f.Fatal(err)
	}
	return logql.NewEngine(st, logql.Options{Timeout: 10 * time.Second, MaxLines: 1000, MaxMetricLines: 100000, MaxQueryLength: 24 * time.Hour})
}

func sqlBroken(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "Parser Error") || strings.Contains(err.Error(), "syntax error"))
}

// FuzzLogQLText puts fuzzed text into a line filter, a regex filter and a
// label matcher. No text may produce SQL DuckDB cannot parse, and |= must
// return exactly the lines containing it.
func FuzzLogQLText(f *testing.F) {
	for _, l := range fuzzLines {
		f.Add(l[:len(l)/2])
	}
	f.Add("it's")
	f.Add(`\`)
	eng := fuzzLogEngine(f)
	ctx := context.Background()
	f.Fuzz(func(t *testing.T, v string) {
		if !utf8.ValidString(v) || v == "" {
			return
		}
		lit := strconv.Quote(v)
		run := func(q string, instant bool) *logql.Result {
			res, err := eng.Query(ctx, "t1", logql.Request{Query: q, Start: fuzzLogT0, End: fuzzLogT0.Add(time.Minute), Step: 10 * time.Second, Limit: 1000, Forward: true, Instant: instant})
			if sqlBroken(err) {
				t.Fatalf("%s: generated SQL does not parse: %v", q, err)
			}
			if err != nil {
				return nil
			}
			return res
		}
		if res := run(`{app=~".+"} |= `+lit, false); res != nil {
			got := 0
			for _, s := range res.Streams {
				for _, e := range s.Entries {
					if !strings.Contains(e.Line, v) {
						t.Fatalf("|= %q returned %q", v, e.Line)
					}
					got++
				}
			}
			want := 0
			for _, l := range fuzzLines {
				if strings.Contains(l, v) {
					want += 3
				}
			}
			if got != want {
				t.Fatalf("|= %q returned %d lines, want %d", v, got, want)
			}
		}
		run(`{app=~".+"} |~ `+lit, false)
		run(`{app=`+lit+`} != "x"`, false)
		run(`sum by (app) (count_over_time({app=~`+lit+`} [1m]))`, false)
		run(`{app="api"} | json | line_format `+lit, false)
	})
}
