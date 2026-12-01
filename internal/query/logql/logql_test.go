package logql_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/push"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func TestParse(t *testing.T) {
	good := []string{
		`{app="a"}`,
		`{app="a", env=~"prod|dev"} |= "error" != "timeout" |~ "5\\d\\d" !~ "ok"`,
		`{app="a"} | json | status >= 500 and method="GET" or duration > 1s`,
		`{app="a"} | logfmt | level=~"err.*", took < 10KB`,
		`{app="a"} | json first="a.b", second="c[0]" | line_format "{{.first}} {{ToUpper .second}}"`,
		`{app="a"} | regexp "(?P<ip>\\S+) (?P<path>\\S+)" | label_format p=path, x="{{.ip}}-1"`,
		`{app="a"} | pattern "<ip> - <_> <path>" | drop __error__, __error_details__ | keep ip`,
		`{app="a"} |= "x" or "y" | decolorize`,
		`count_over_time({app="a"}[5m])`,
		`sum by (level) (count_over_time({app="a"} | drop __error__ [1m]))`,
		`sum(rate({app="a"} |= "error" [1m])) by (env)`,
		`avg_over_time({app="a"} | json | unwrap duration(took) [5m]) by (path)`,
		`quantile_over_time(0.99, {app="a"} | logfmt | unwrap latency [5m]) by (path)`,
		`topk(3, sum by (path) (rate({app="a"}[5m])))`,
		`sum(rate({app="a"}[1m])) / sum(rate({app="b"}[1m])) * 100`,
		`sum(count_over_time({app="a"}[1m])) > bool 10`,
		`absent_over_time({app="a"}[5m])`,
		`bytes_rate({app="a"}[1m] offset 5m)`,
		`label_replace(sum by (p) (rate({app="a"}[1m])), "x", "$1", "p", "(.*)")`,
		`vector(1) + 2`,
	}
	for _, q := range good {
		if _, err := logql.Parse(q); err != nil {
			t.Errorf("Parse(%q): %v", q, err)
		}
	}
	bad := []string{`{app="a"`, `count_over_time({app="a"})`, `{app="a"} | json |`, `sum(`}
	for _, q := range bad {
		if _, err := logql.Parse(q); err == nil {
			t.Errorf("Parse(%q) should fail", q)
		}
	}
}

func run(t *testing.T, stages string, body string, labels map[string]string) (*logql.Line, bool) {
	t.Helper()
	e, err := logql.Parse(`{a="b"} ` + stages)
	if err != nil {
		t.Fatal(err)
	}
	p, err := logql.Compile(e.(*logql.LogExpr).Stages)
	if err != nil {
		t.Fatal(err)
	}
	l := &logql.Line{Body: body, Labels: map[string]string{}}
	for k, v := range labels {
		l.Labels[k] = v
	}
	return l, p.Process(l)
}

func TestPipeline(t *testing.T) {
	l, ok := run(t, `| json | status >= 500`, `{"status": 503, "req": {"path": "/x", "id": "a.b"}, "msg": "boom"}`, map[string]string{"app": "a"})
	if !ok || l.Labels["req_path"] != "/x" || l.Labels["status"] != "503" {
		t.Fatalf("json: %v %v", ok, l.Labels)
	}
	if _, ok := run(t, `| json | status >= 500`, `{"status": 200}`, nil); ok {
		t.Fatal("numeric filter should drop")
	}
	l, ok = run(t, `| logfmt | line_format "{{.msg}}/{{.app_extracted}}"`, `level=info msg="hello world" app=x`, map[string]string{"app": "a"})
	if !ok || l.Body != "hello world/x" {
		t.Fatalf("logfmt: %q %v", l.Body, l.Labels)
	}
	l, ok = run(t, `| pattern "<ip> - <_> \"<method> <path>\"" | method="GET"`, `1.2.3.4 - - "GET /index"`, nil)
	if !ok || l.Labels["ip"] != "1.2.3.4" || l.Labels["path"] != "/index" {
		t.Fatalf("pattern: %v %v", ok, l.Labels)
	}
	l, ok = run(t, `| regexp "took=(?P<took>\\S+)" | took > 1s | label_format t2=took | drop took`, `x took=1500ms`, nil)
	if !ok || l.Labels["t2"] != "1500ms" || l.Labels["took"] != "" {
		t.Fatalf("regexp/duration: %v %v", ok, l.Labels)
	}
	l, ok = run(t, `| json`, `not json`, nil)
	if !ok || l.Labels["__error__"] != "JSONParserErr" {
		t.Fatalf("json error: %v", l.Labels)
	}
	if _, ok := run(t, `|= "a" or "zzz"`, `xyz`, nil); ok {
		t.Fatal("or filter")
	}
	if _, ok := run(t, `|= "q" or "y"`, `xyz`, nil); !ok {
		t.Fatal("or filter should match")
	}
	l, ok = run(t, `| json | unwrap duration(took)`, `{"took":"250ms"}`, nil)
	if !ok || l.Value != 0.25 {
		t.Fatalf("unwrap: %v %v", ok, l.Value)
	}
}

func TestEngine(t *testing.T) {
	st := testutil.Store(t, nil)
	conv := ingest.NewLogsConverter(nil)
	base := time.Now().Add(-10 * time.Minute).Truncate(time.Minute)
	var req push.PushRequest
	for _, app := range []string{"api", "web"} {
		s := push.Stream{Labels: fmt.Sprintf(`{app=%q, env="prod"}`, app)}
		for i := 0; i < 120; i++ {
			lvl := "info"
			if i%10 == 0 {
				lvl = "error"
			}
			s.Entries = append(s.Entries, push.Entry{
				Timestamp: base.Add(time.Duration(i) * 5 * time.Second),
				Line:      fmt.Sprintf(`{"level":%q,"path":"/p%d","took_ms":%d}`, lvl, i%3, i),
			})
		}
		req.Streams = append(req.Streams, s)
	}
	b, n, err := conv.ConvertLoki("t1", &req)
	if err != nil || n != 240 {
		t.Fatal(err, n)
	}
	// Half in the lake, half hot.
	half := &store.Batch{Rows: map[*store.Table][][]any{store.Logs: b.Rows[store.Logs][:120]}}
	rest := &store.Batch{Rows: map[*store.Table][][]any{store.Logs: b.Rows[store.Logs][120:]}}
	if err := st.Append(store.SignalLogs, half); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := st.Append(store.SignalLogs, rest); err != nil {
		t.Fatal(err)
	}
	eng := logql.NewEngine(st, logql.Options{})
	ctx := context.Background()
	start, end := base, base.Add(10*time.Minute)

	res, err := eng.Query(ctx, "t1", logql.Request{Query: `{app="api"} | json | level="error"`, Start: start, End: end, Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, s := range res.Streams {
		total += len(s.Entries)
	}
	if total != 12 {
		t.Fatalf("error lines = %d, want 12", total)
	}
	res, err = eng.Query(ctx, "t1", logql.Request{Query: `{env="prod"}`, Start: start, End: end, Limit: 7})
	if err != nil {
		t.Fatal(err)
	}
	total = 0
	var last int64 = 1 << 62
	for _, s := range res.Streams {
		total += len(s.Entries)
		for _, e := range s.Entries {
			if e.Ts > last {
				t.Fatal("backward order broken within stream")
			}
			last = e.Ts
		}
		last = 1 << 62
	}
	if total != 7 {
		t.Fatalf("limit: got %d", total)
	}

	sum := func(q string) float64 {
		res, err := eng.Query(ctx, "t1", logql.Request{Query: q, Start: end, End: end, Instant: true})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		v := 0.0
		for _, s := range res.Series {
			v += s.Points[0].V
		}
		return v
	}
	// SQL fast path and Go path must agree.
	fast := sum(`sum(count_over_time({env="prod"}[11m]))`)
	slow := sum(`sum(count_over_time({env="prod"} | json [11m]))`)
	if fast != 240 || slow != fast {
		t.Fatalf("count fast=%v slow=%v", fast, slow)
	}
	if v := sum(`sum by (level) (count_over_time({env="prod"} | json | level="error" [11m]))`); v != 24 {
		t.Fatalf("errors = %v", v)
	}
	if v := sum(`sum(count_over_time({env="prod"} |= "error" [11m]))`); v != 24 {
		t.Fatalf("pushed filter = %v", v)
	}
	if v := sum(`max_over_time({app="api"} | json | unwrap took_ms [11m]) by (app)`); v != 119 {
		t.Fatalf("unwrap max = %v", v)
	}
	if v := sum(`sum(rate({app="web"}[11m])) * 660`); v < 119.9 || v > 120.1 {
		t.Fatalf("rate*660 = %v", v)
	}
	res, err = eng.Query(ctx, "t1", logql.Request{Query: `sum by (app) (count_over_time({env="prod"}[1m]))`, Start: start, End: end, Step: time.Minute})
	if err != nil || res.Type != logql.TypeMatrix || len(res.Series) != 2 {
		t.Fatalf("range metric: %v %+v", err, res)
	}
	names, err := eng.LabelNames(ctx, "t1", "", start, end)
	if err != nil || len(names) != 3 { // app, env, service_name
		t.Fatalf("labels: %v %v", names, err)
	}
	if _, err := eng.Query(ctx, "t1", logql.Request{Query: `{app=~".*"}`, Start: start, End: end}); err == nil {
		t.Fatal("empty-compatible selector should be rejected")
	}
	if got, _ := eng.Query(ctx, "other", logql.Request{Query: `{env="prod"}`, Start: start, End: end}); len(got.Streams) != 0 {
		t.Fatal("tenant leak")
	}
}
