//go:build duckdb_arrow

package server_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

// spanBatch has n spans of one service in as many traces, 30 ms each. The
// first errs of them failed.
func spanBatch(service, name string, seq, n, errs int, at time.Time) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", service)
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	for i := range n {
		sp := spans.AppendEmpty()
		id := fmt.Sprintf("%08d%08d", seq, i)
		sp.SetTraceID(pcommon.TraceID([]byte(id)))
		sp.SetSpanID(pcommon.SpanID([]byte(id[8:])))
		sp.SetName(name)
		sp.SetKind(ptrace.SpanKindServer)
		sp.SetStartTimestamp(pcommon.NewTimestampFromTime(at))
		sp.SetEndTimestamp(pcommon.NewTimestampFromTime(at.Add(30 * time.Millisecond)))
		if i < errs {
			sp.Status().SetCode(ptrace.StatusCodeError)
		}
	}
	return td
}

func sendSpans(t *testing.T, s *server.Server, tenant string, td ptrace.Traces) {
	t.Helper()
	if _, err := s.Ingest.OTLPTraces(t.Context(), tenant, td, 0); err != nil {
		t.Fatal(err)
	}
}

// value evaluates an instant query with a single result; -1 without one.
func (c *client) value(query string, at time.Time) float64 {
	c.t.Helper()
	r := c.get("/api/v1/query", url.Values{"query": {query}, "time": {strconv.FormatInt(at.Unix()+1, 10)}})
	res := r["data"].(map[string]any)["result"].([]any)
	if len(res) != 1 {
		return -1
	}
	v, err := strconv.ParseFloat(res[0].(map[string]any)["value"].([]any)[1].(string), 64)
	if err != nil {
		c.t.Fatal(err)
	}
	return v
}

func (c *client) want(query string, at time.Time, want float64) {
	c.t.Helper()
	if got := c.value(query, at); got != want {
		c.t.Errorf("%s = %v, want %v", query, got, want)
	}
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func startSpanMetricsServer(t *testing.T, cfg *config.Config) (*server.Server, *client) {
	t.Helper()
	s, err := server.New(context.Background(), cfg, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(func() {
		hs.Close()
		_ = s.Store.Close(context.Background())
	})
	return s, &client{t: t, url: hs.URL}
}

func TestSpanMetricsOffByDefault(t *testing.T) {
	s, _ := startSpanMetricsServer(t, testutil.Config(t))
	if s.Ingest.SpanMetrics != nil {
		t.Fatal("span metrics are on without OBSD_SPAN_METRICS")
	}
	sendSpans(t, s, "acme", spanBatch("web", "GET /", 1, 1, 0, time.Now()))
}

func TestSpanMetricsSettings(t *testing.T) {
	for name, bad := range map[string]string{
		"OBSD_SPAN_METRICS": "yes", "OBSD_SPAN_METRICS_INTERVAL": "10ms", "OBSD_SPAN_METRICS_LIMIT": "0",
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, bad)
			if _, err := server.New(t.Context(), testutil.Config(t), quietLog()); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("err = %v, want one that names %s", err, name)
			}
		})
	}
}

func TestSpanMetricsStandalone(t *testing.T) {
	t.Setenv("OBSD_SPAN_METRICS", "on")
	s, c := startSpanMetricsServer(t, testutil.Config(t))
	start := time.Now()
	sendSpans(t, s, "acme", spanBatch("web", "GET /pay", 1, 40, 4, start))
	sendSpans(t, s, "acme", spanBatch("db", "SELECT", 2, 10, 0, start))
	sendSpans(t, s, "other", spanBatch("web", "GET /pay", 3, 7, 0, start)) // another tenant
	at := start.Add(15 * time.Second)
	s.Ingest.SpanMetrics.Write(at)

	c.want(`sum(traces_span_metrics_calls_total)`, at, 50)
	c.want(`traces_span_metrics_calls_total{service_name="web",span_name="GET /pay",span_kind="SPAN_KIND_SERVER",status_code="STATUS_CODE_ERROR"}`, at, 4)
	c.want(`sum(traces_span_metrics_duration_milliseconds_sum)`, at, 1500)
	c.want(`sum(traces_span_metrics_duration_milliseconds_count)`, at, 50)
	c.want(`sum(traces_span_metrics_duration_milliseconds_bucket{le="10"})`, at, 0)
	c.want(`sum(traces_span_metrics_duration_milliseconds_bucket{le="50"})`, at, 50)
	c.want(`sum(traces_span_metrics_duration_milliseconds_bucket{le="+Inf"})`, at, 50)
	// The zero before the first sample lets rate() see the first spans.
	if v := c.value(`sum(increase(traces_span_metrics_calls_total[1m]))`, at); v < 50 {
		t.Errorf("increase after the first write = %v, want at least 50", v)
	}

	sendSpans(t, s, "acme", spanBatch("web", "GET /pay", 4, 5, 0, start))
	at = at.Add(15 * time.Second)
	s.Ingest.SpanMetrics.Write(at)
	c.want(`sum(traces_span_metrics_calls_total)`, at, 55)

	// An hour without spans ends a series; the metric then goes stale.
	idle := at.Add(2 * time.Hour)
	s.Ingest.SpanMetrics.Write(idle)
	if v := c.value(`sum(traces_span_metrics_calls_total)`, idle); v != -1 {
		t.Errorf("an idle series is still written: %v", v)
	}
	if n := s.Ingest.SpanMetrics.Statistics().Combinations; n != 0 {
		t.Errorf("%d idle combinations are still counted", n)
	}
}

func TestSpanMetricsLimit(t *testing.T) {
	t.Setenv("OBSD_SPAN_METRICS", "on")
	t.Setenv("OBSD_SPAN_METRICS_LIMIT", "2")
	s, c := startSpanMetricsServer(t, testutil.Config(t))
	start := time.Now()
	for i := range 5 {
		sendSpans(t, s, "acme", spanBatch("web", fmt.Sprintf("GET /%d", i), i, 3, 0, start))
	}
	at := start.Add(15 * time.Second)
	s.Ingest.SpanMetrics.Write(at)
	c.want(`sum(traces_span_metrics_calls_total)`, at, 15)
	c.want(`count(traces_span_metrics_calls_total)`, at, 3)
	c.want(`traces_span_metrics_calls_total{otel_metric_overflow="true"}`, at, 9)
	if _, b := c.do("GET", "/metrics", "", nil, nil); !strings.Contains(string(b), "obsd_span_metrics_overflow_spans_total 9\n") {
		t.Error("/metrics does not report the 9 overflow spans")
	}
}

// The last spans before a stop are written while the server shuts down, and
// WAL replay does not count spans again.
func TestSpanMetricsShutdownAndRestart(t *testing.T) {
	t.Setenv("OBSD_SPAN_METRICS", "on")
	t.Setenv("OBSD_WAL_DIR", filepath.Join(t.TempDir(), "wal"))
	cfg := testutil.Config(t)
	cfg.Server.HTTPListen, cfg.Server.OTLPGRPCListen, cfg.Server.OTLPHTTPListen = "127.0.0.1:0", "", ""
	s, err := server.New(context.Background(), cfg, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	sendSpans(t, s, "acme", spanBatch("web", "GET /pay", 1, 20, 0, time.Now()))
	time.Sleep(5 * time.Millisecond) // the counter's zero is older than its first value
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	at := time.Now()

	s, c := startSpanMetricsServer(t, cfg)
	c.want(`sum(traces_span_metrics_calls_total)`, at, 20)
	if n := s.Ingest.SpanMetrics.Statistics().Combinations; n != 0 {
		t.Errorf("a restart counted %d combinations from old spans", n)
	}
}

// HA: ingesters forward spans to each other, each counts what it stores, and
// a querier's total is the number of stored spans.
func TestSpanMetricsAcrossIngesters(t *testing.T) {
	t.Setenv("OBSD_SPAN_METRICS", "on")
	dir, mr := t.TempDir(), miniredis.RunT(t)
	ings := []testIngester{
		startPeerIngester(t, dir, mr.Addr(), "ing-0"),
		startPeerIngester(t, dir, mr.Addr(), "ing-1"),
		startPeerIngester(t, dir, mr.Addr(), "ing-2"),
	}
	start := time.Now()
	sent := 0
	for i, ing := range ings {
		ing.srv.Store.InvalidateCluster()
		for j := range 4 {
			sendSpans(t, ing.srv, "acme", spanBatch("web", "GET /pay", 10*i+j, 25, 5, start))
			sent += 25
		}
	}
	at := start.Add(15 * time.Second)
	for _, ing := range ings {
		ing.srv.Ingest.SpanMetrics.Write(at)
	}

	t.Setenv("OBSD_ADVERTISE_URL", "")
	t.Setenv("OBSD_NODE_ID", "")
	cfg := testutil.Config(t)
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.sqlite")
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Roles = []string{"query"}
	q, c := startSpanMetricsServer(t, cfg)
	if q.Ingest.SpanMetrics != nil {
		t.Error("a querier counts spans")
	}
	check := func(stage string) {
		t.Helper()
		t.Log(stage)
		c.want(`sum(traces_span_metrics_calls_total)`, at, float64(sent))
		c.want(`sum(traces_span_metrics_calls_total{status_code="STATUS_CODE_ERROR"})`, at, float64(sent)/5)
		c.want(`count(count by (instance) (traces_span_metrics_calls_total))`, at, 3)
	}
	check("hot")
	for _, ing := range ings {
		if err := ing.srv.Store.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var stored int
	if err := ings[0].srv.Store.DB.QueryRowContext(t.Context(), "SELECT count(*) FROM lake.spans").Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != sent {
		t.Fatalf("%d spans stored, %d sent", stored, sent)
	}
	check("lake")
}
