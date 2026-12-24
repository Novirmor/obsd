//go:build duckdb_arrow

package server_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

const dashboardDir = "../../examples/grafana/dashboards"

type dashboard struct {
	UID    string `json:"uid"`
	Panels []struct {
		Title   string `json:"title"`
		Targets []struct {
			Expr       string `json:"expr"`
			Service    string `json:"service"`
			Datasource struct {
				Type string `json:"type"`
			} `json:"datasource"`
		} `json:"targets"`
	} `json:"panels"`
}

func readDashboards(t *testing.T) map[string]dashboard {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dashboardDir, "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no dashboards: %v", err)
	}
	out := map[string]dashboard{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var d dashboard
		if err := json.Unmarshal(b, &d); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out[filepath.Base(f)] = d
	}
	return out
}

// The variables as Grafana fills them in with every service selected.
var dashboardVars = strings.NewReplacer(
	"$__rate_interval", "1m", "$__range", "1h", "$__auto", "1m",
	"$service", "shop", "$level", ".*", "$search", "", "$job", ".*", "$instance", ".*",
)

// Every query of the shipped dashboards returns data from a server that has
// spans, errors and logs. The dashboard of obsd itself needs a scraper, so its
// queries must parse and name metrics that /metrics serves.
func TestDashboards(t *testing.T) {
	t.Setenv("OBSD_SPAN_METRICS", "on")
	t.Setenv("OBSD_BACKUP_DIR", filepath.Join(t.TempDir(), "backups"))
	s, err := server.New(t.Context(), testutil.Config(t), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Store.Close(t.Context()) })
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	c := &client{t: t, url: ts.URL}

	now := time.Now().Truncate(time.Second)
	for i := range 3 { // three points, so that rate() has two of them in any minute
		at := now.Add(time.Duration(i-3) * 15 * time.Second)
		sendSpans(t, s, "acme", spanBatch("shop", "GET /", i, 10, 2, at))
		s.Ingest.SpanMetrics.Write(at)
	}
	if _, err := s.Ingest.OTLPLogs(t.Context(), "acme", errorLog("shop", now.Add(-10*time.Second)), 0); err != nil {
		t.Fatal(err)
	}
	_, body := c.do(http.MethodGet, "/metrics", "", nil, nil)
	served := string(body)
	selfMetric := regexp.MustCompile(`obsd_[a-z_]+`)

	for file, d := range readDashboards(t) {
		for _, p := range d.Panels {
			for _, target := range p.Targets {
				name := file + ", " + p.Title
				query := dashboardVars.Replace(target.Expr)
				if strings.Contains(query, "$") {
					t.Errorf("%s: unknown variable in %s", name, query)
				}
				if n := dashboardResults(c, target.Datasource.Type, query, now); n == 0 && file != "obsd.json" {
					t.Errorf("%s: no data for %s", name, query)
				}
				for _, m := range selfMetric.FindAllString(query, -1) {
					if !strings.Contains(served, "# TYPE "+m+" ") {
						t.Errorf("%s: /metrics has no %s", name, m)
					}
				}
			}
		}
	}
}

// dashboardResults runs one query and returns the number of results. A query
// that fails ends the test.
func dashboardResults(c *client, source, query string, now time.Time) int {
	c.t.Helper()
	start, end := now.Add(-5*time.Minute), now.Add(time.Second)
	nanos := func(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }
	switch source {
	case "prometheus":
		r := c.get("/api/v1/query", url.Values{"query": {query}, "time": {strconv.FormatInt(end.Unix(), 10)}})
		return len(r["data"].(map[string]any)["result"].([]any))
	case "loki":
		r := c.get("/loki/api/v1/query_range", url.Values{"query": {query}, "start": {nanos(start)}, "end": {nanos(end)}, "step": {"60"}})
		return len(r["data"].(map[string]any)["result"].([]any))
	case "jaeger":
		micros := func(t time.Time) string { return strconv.FormatInt(t.UnixMicro(), 10) }
		r := c.get("/jaeger/api/traces", url.Values{"service": {"shop"}, "start": {micros(start)}, "end": {micros(end)}, "limit": {"50"}})
		return len(r["data"].([]any))
	}
	c.t.Errorf("unknown data source %q", source)
	return 0
}

func errorLog(service string, at time.Time) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", service)
	lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	lr.SetTimestamp(pcommon.NewTimestampFromTime(at))
	lr.SetSeverityText("ERROR")
	lr.Body().SetStr("payment failed")
	return ld
}

// Links between dashboards name a dashboard that exists.
func TestDashboardLinks(t *testing.T) {
	boards := readDashboards(t)
	uids := map[string]bool{}
	for _, d := range boards {
		uids[d.UID] = true
	}
	link := regexp.MustCompile(`"/d/([a-z-]+)`)
	total := 0
	for file := range boards {
		b, err := os.ReadFile(filepath.Join(dashboardDir, file))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range link.FindAllStringSubmatch(string(b), -1) {
			total++
			if !uids[m[1]] {
				t.Errorf("%s links to %s, which does not exist", file, m[1])
			}
		}
	}
	if total == 0 {
		t.Fatal("no links found")
	}
}
