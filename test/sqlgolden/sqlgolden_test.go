// Package sqlgolden records every SQL statement obsd sends to DuckDB for a
// fixed workload, and compares it with testdata/statements.sql. A change to
// how SQL is built (internal/sqlb, the compilers, the store) must keep this
// file byte-identical unless the SQL is meant to change; then rerun with
// -update and review the diff.
package sqlgolden

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/push"
	"github.com/prometheus/prometheus/model/labels"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/query/traces"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

var update = flag.Bool("update", false, "rewrite testdata/statements.sql from this run")

const golden = "testdata/statements.sql"

// Statement separator in the golden file: statements span several lines.
const sep = "\n-- ;;\n"

var logT0 = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func TestGeneratedSQL(t *testing.T) {
	got := strings.Join(recordStatements(t), sep) + "\n"
	if *update {
		if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatalf("%v (run with -update to create it)", err)
	}
	if got != string(want) {
		gotS, wantS := strings.Split(got, sep), strings.Split(string(want), sep)
		for _, s := range wantS {
			if !slices.Contains(gotS, s) {
				t.Errorf("statement no longer generated:\n%s", s)
			}
		}
		for _, s := range gotS {
			if !slices.Contains(wantS, s) {
				t.Errorf("new statement:\n%s", s)
			}
		}
		t.Fatal("generated SQL differs from " + golden + " (go test ./test/sqlgolden -update after review)")
	}
}

// recordStatements runs the workload with DuckDB's query log on and returns
// the distinct statements, normalized and sorted.
func recordStatements(t *testing.T) []string {
	t.Setenv("OBSD_DUCKDB_SETTINGS", "enable_logging=true;enabled_log_types=QueryLog")
	t.Setenv("OBSD_APPEND_LAG", "0") // every write group flushes: a fixed statement sequence
	cfg := testutil.Config(t)
	tmp := filepath.Dir(cfg.Storage.LocalDataPath)
	st := testutil.Store(t, cfg)
	ctx := context.Background()

	runMetrics(t, ctx, st)
	runLogs(t, ctx, st)
	runTraces(t, ctx, st)

	rows, err := st.DB.QueryContext(ctx, "SELECT message FROM duckdb_logs WHERE type = 'QueryLog'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var m string
		if err := rows.Scan(&m); err != nil {
			t.Fatal(err)
		}
		if m = normalize(m, tmp); m != "" {
			seen[m] = true
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	slices.Sort(out)
	if len(out) < 50 {
		t.Fatalf("only %d statements recorded: is the DuckDB query log on?", len(out))
	}
	return out
}

var (
	flushToken = regexp.MustCompile(`flush-[A-Z2-7]+`)
	walInfo    = regexp.MustCompile(`wal:[^']*`)
	// Hot tables dropped by the asynchronous GC: their timing varies.
	gcDrop = regexp.MustCompile(`^DROP TABLE IF EXISTS memory\.main\.`)
)

func normalize(s, tmp string) string {
	s = strings.TrimSpace(s)
	// DuckLake's own catalog statements quote the metadata schema; obsd's
	// reads of it do not. Those carry UUIDs and file statistics, not obsd SQL.
	if s == "" || gcDrop.MatchString(s) || strings.Contains(s, "duckdb_logs") ||
		strings.Contains(s, `"__ducklake_metadata_lake"`) {
		return ""
	}
	s = strings.ReplaceAll(s, tmp, "<TMP>")
	s = flushToken.ReplaceAllString(s, "flush-<TOKEN>")
	return walInfo.ReplaceAllString(s, "wal:<SEGMENTS>")
}

func runMetrics(t *testing.T, ctx context.Context, st *store.Store) {
	w := ingest.NewMetricsWriter(st, nil, 0, &ingest.Stats{})
	mid := testutil.PromT0.Add(testutil.PromDataDuration / 2).UnixMilli()
	floats, hists := testutil.GenPromData(), testutil.GenPromHistData()
	for _, first := range []bool{true, false} {
		var ss []ingest.Series
		for _, s := range floats {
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
		for _, s := range hists {
			var hs []ingest.HistogramSample
			for _, p := range s.Hists {
				if (p.T < mid) == first {
					hs = append(hs, testutil.IngestHistogram(p))
				}
			}
			if len(hs) > 0 {
				ss = append(ss, ingest.Series{Labels: append(model.Labels{}, s.Ls...), Histograms: hs})
			}
		}
		if _, err := w.Write("t1", ss, []ingest.Metadata{{Metric: "demo_items", Type: "gauge", Help: "items"}}); err != nil {
			t.Fatal(err)
		}
		if first {
			if err := st.Flush(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	eng := promql.NewEngine(st, promql.Options{Lookback: 5 * time.Minute, Timeout: time.Minute, MaxConcurrent: 1, MaxSamples: 50_000_000})
	start, end := testutil.PromT0.Add(10*time.Minute), testutil.PromT0.Add(testutil.PromDataDuration)
	for _, q := range append(append([]string{}, testutil.PromQueries...), testutil.PromHistQueries...) {
		// Errors are part of the workload: an unsupported query still builds SQL.
		_, _ = eng.Range(ctx, "t1", q, start, end, time.Minute)
		_, _ = eng.Instant(ctx, "t1", q, testutil.PromT0.Add(37*time.Minute))
	}
	sel := [][]*labels.Matcher{{labels.MustNewMatcher(labels.MatchRegexp, "__name__", "demo_.*"), labels.MustNewMatcher(labels.MatchNotEqual, "job", "it's")}}
	if _, err := eng.Series(ctx, "t1", sel, start, end, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.LabelValues(ctx, "t1", "instance", sel, start, end, 100); err != nil {
		t.Fatal(err)
	}
}

func runLogs(t *testing.T, ctx context.Context, st *store.Store) {
	var req push.PushRequest
	for _, app := range []string{"api", "web"} {
		s := push.Stream{Labels: fmt.Sprintf(`{app=%q, env="prod"}`, app)}
		for i := range 60 {
			s.Entries = append(s.Entries, push.Entry{
				Timestamp: logT0.Add(time.Duration(i) * 5 * time.Second),
				Line:      fmt.Sprintf(`{"level":%q,"path":"/p%d","took_ms":%d} trace=%d`, []string{"info", "error"}[i%2], i%3, i, i),
			})
		}
		req.Streams = append(req.Streams, s)
	}
	b, _, err := ingest.NewLogsConverter(nil).ConvertLoki("t1", &req)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Append(store.SignalLogs, b); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	eng := logql.NewEngine(st, logql.Options{Timeout: time.Minute, MaxLines: 1000, MaxMetricLines: 100000, MaxQueryLength: 30 * 24 * time.Hour})
	start, end := logT0, logT0.Add(10*time.Minute)
	for _, q := range []string{
		`{app="api"}`,
		`{app=~"a.*", env!="dev"} |= "error" != "debug"`,
		`{app="web"} |~ "p[12]" !~ "x'y"`,
		`{app="api"} | json | level="error"`,
		`{app="api"} | logfmt | took_ms > 10`,
		`{app="api"} | json | line_format "{{.path}}"`,
		`count_over_time({app="api"}[1m])`,
		`sum by (app) (rate({env="prod"} |= "error" [5m]))`,
		`sum by (level) (count_over_time({app="api"} | json [5m]))`,
		`avg_over_time({app="api"} | json | unwrap took_ms [5m])`,
		`topk(1, sum by (app) (bytes_over_time({env="prod"}[5m])))`,
	} {
		_, _ = eng.Query(ctx, "t1", logql.Request{Query: q, Start: start, End: end, Step: time.Minute, Limit: 100})
		_, _ = eng.Query(ctx, "t1", logql.Request{Query: q, Start: start, End: end, Instant: true})
	}
	if _, err := eng.LabelValues(ctx, "t1", "app", `{env="prod"}`, start, end); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Series(ctx, "t1", []string{`{app=~"a.*"}`}, start, end); err != nil {
		t.Fatal(err)
	}
}

func runTraces(t *testing.T, ctx context.Context, st *store.Store) {
	td := ptrace.NewTraces()
	for svc, ops := range map[string][]string{"api": {"GET /items", "GET /item/{id}"}, "db": {"SELECT"}} {
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", svc)
		ss := rs.ScopeSpans().AppendEmpty()
		for i, op := range ops {
			sp := ss.Spans().AppendEmpty()
			sp.SetName(op)
			sp.SetTraceID(pcommon.TraceID([16]byte{1, byte(i)}))
			sp.SetSpanID(pcommon.SpanID([8]byte{2, byte(i), byte(len(svc))}))
			sp.SetStartTimestamp(pcommon.NewTimestampFromTime(logT0.Add(time.Duration(i) * time.Second)))
			sp.SetEndTimestamp(pcommon.NewTimestampFromTime(logT0.Add(time.Duration(i)*time.Second + 20*time.Millisecond)))
			sp.Attributes().PutStr("http.route", "/it's")
		}
	}
	b, _ := ingest.ConvertTraces("t1", td)
	if err := st.Append(store.SignalTraces, b); err != nil {
		t.Fatal(err)
	}
	eng := traces.NewEngine(st, time.Minute, 24*time.Hour)
	start, end := logT0.Add(-time.Minute), logT0.Add(time.Hour)
	if _, err := eng.Services(ctx, "t1", start, end); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Operations(ctx, "t1", "api", "", start, end); err != nil {
		t.Fatal(err)
	}
	found, err := eng.Find(ctx, "t1", traces.FindParams{Service: "api", Operation: "GET /items", Tags: map[string]string{"http.route": "/it's"}, MinDuration: time.Millisecond, Start: start, End: end, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(found) > 0 {
		if _, err := eng.Get(ctx, "t1", found[0].TraceID, start, end); err != nil {
			t.Fatal(err)
		}
	}
	// The split-mode hot read, as an ingester serves it to a querier
	// pinned at the current lake version.
	var version int64
	if err := st.DB.QueryRowContext(ctx, "SELECT max(snapshot_id) FROM __ducklake_metadata_lake.ducklake_snapshot").Scan(&version); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	for _, tbl := range []string{"metrics_samples", "logs", "spans"} {
		if _, err := st.ServeHot(ctx, &buf, tbl, version, 0, store.RemoteFilter{}); err != nil {
			t.Fatalf("ServeHot %s: %v", tbl, err)
		}
	}
}
