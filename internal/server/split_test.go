//go:build duckdb_arrow

package server_test

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

// Split mode: a querier sees the ingester's not yet flushed rows, exactly
// once, before and after the ingester's flush.
func TestSplitQuerierReadsIngesterHot(t *testing.T) {
	dir := t.TempDir()
	cfgFor := func(roles ...string) *config.Config {
		cfg := testutil.Config(t)
		cfg.Storage.Catalog.Type = "sqlite"
		cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.sqlite")
		cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
		cfg.Roles = roles
		return cfg
	}
	t.Setenv("OBSD_WAL_DIR", filepath.Join(dir, "wal"))
	ing, err := server.New(context.Background(), cfgFor("ingest", "compact"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer ing.Store.Close(context.Background())
	ihs := httptest.NewServer(ing.Handler())
	defer ihs.Close()
	t.Setenv("OBSD_INGESTER_URLS", ihs.URL)
	qry, err := server.New(context.Background(), cfgFor("query"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer qry.Store.Close(context.Background())
	qhs := httptest.NewServer(qry.Handler())
	defer qhs.Close()
	ic, qc := &client{t: t, url: ihs.URL}, &client{t: t, url: qhs.URL}

	now := time.Now().Truncate(time.Second)
	var wr prompb.WriteRequest
	for s := 0; s < 3; s++ {
		ts := prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "req_total"}, {Name: "job", Value: "api"}, {Name: "pod", Value: fmt.Sprint(s)}}}
		for i := 0; i <= 20; i++ {
			ts.Samples = append(ts.Samples, prompb.Sample{Timestamp: now.Add(time.Duration(i-20) * 15 * time.Second).UnixMilli(), Value: float64(i * 30)})
		}
		wr.Timeseries = append(wr.Timeseries, ts)
	}
	raw, _ := wr.Marshal()
	if code, b := ic.do("POST", "/api/v1/write", "application/x-protobuf", snappy.Encode(nil, raw), map[string]string{"Content-Encoding": "snappy"}); code != 204 {
		t.Fatalf("remote write: %d %s", code, b)
	}
	lp := fmt.Sprintf(`{"streams":[{"stream":{"job":"batch"},"values":[["%d","one"],["%d","two"]]}]}`, now.Add(-2*time.Second).UnixNano(), now.Add(-time.Second).UnixNano())
	if code, b := ic.do("POST", "/loki/api/v1/push", "application/json", []byte(lp), nil); code != 204 {
		t.Fatalf("loki push: %d %s", code, b)
	}
	check := func(stage string) {
		t.Helper()
		// Grouped rate (fast path, series from the remote index) and a plain selector.
		r := qc.get("/api/v1/query_range", url.Values{
			"query": {`sum by (job) (rate(req_total[2m]))`},
			"start": {strconv.FormatInt(now.Add(-2*time.Minute).Unix(), 10)}, "end": {strconv.FormatInt(now.Unix(), 10)}, "step": {"15"},
		})
		res := r["data"].(map[string]any)["result"].([]any)
		if len(res) != 1 {
			t.Fatalf("%s: grouped rate: %v", stage, r)
		}
		vals := res[0].(map[string]any)["values"].([]any)
		last, _ := strconv.ParseFloat(vals[len(vals)-1].([]any)[1].(string), 64)
		if math.Abs(last-6) > 1e-9 { // 3 series × 2/s
			t.Fatalf("%s: grouped rate last value %v, want 6 (%v)", stage, last, vals)
		}
		r = qc.get("/api/v1/query", url.Values{"query": {`count(req_total)`}, "time": {strconv.FormatInt(now.Unix(), 10)}})
		if v := r["data"].(map[string]any)["result"].([]any)[0].(map[string]any)["value"].([]any)[1]; v != "3" {
			t.Fatalf("%s: count = %v, want 3", stage, v)
		}
		r = qc.get("/loki/api/v1/query", url.Values{"query": {`sum(count_over_time({job="batch"}[1m]))`}, "time": {strconv.FormatInt(now.Add(time.Second).UnixNano(), 10)}})
		if v := r["data"].(map[string]any)["result"].([]any)[0].(map[string]any)["value"].([]any)[1]; v != "2" {
			t.Fatalf("%s: log count = %v, want 2", stage, v)
		}
	}
	check("before the ingester's flush")
	if code, b := ic.do("POST", "/api/v1/admin/flush", "", nil, nil); code != 204 {
		t.Fatalf("flush: %d %s", code, b)
	}
	check("after the flush, within the grace period")
	time.Sleep(6 * time.Second) // past OBSD_HOT_GRACE: dropped on the ingester, in the lake for the querier
	check("after the grace period")
}

// Split with Redis: a querier's cached result must not survive a late write
// the ingester accepted, and without Redis late writes are refused rather
// than accepted unmarked.
func TestSplitSharedCacheSeesIngesterLateWrites(t *testing.T) {
	dir := t.TempDir()
	cfgFor := func(roles ...string) *config.Config {
		cfg := testutil.Config(t)
		cfg.Storage.Catalog.Type = "sqlite"
		cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.sqlite")
		cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
		cfg.Roles = roles
		return cfg
	}
	mr := miniredis.RunT(t)
	t.Setenv("OBSD_WAL_DIR", filepath.Join(dir, "wal"))
	t.Setenv("OBSD_REDIS_ADDR", mr.Addr())
	ing, err := server.New(context.Background(), cfgFor("ingest", "compact"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer ing.Store.Close(context.Background())
	ihs := httptest.NewServer(ing.Handler())
	defer ihs.Close()
	t.Setenv("OBSD_INGESTER_URLS", ihs.URL)
	qry, err := server.New(context.Background(), cfgFor("query"), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer qry.Store.Close(context.Background())
	qhs := httptest.NewServer(qry.Handler())
	defer qhs.Close()
	ic, qc := &client{t: t, url: ihs.URL}, &client{t: t, url: qhs.URL}

	base := time.Now().Add(-40 * time.Minute).Truncate(time.Minute) // well past the 5m lateness bound
	write := func(offset time.Duration, step float64) int {
		var wr prompb.WriteRequest
		ts := prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "req_total"}, {Name: "job", Value: "api"}}}
		for i := 0; i <= 40; i++ {
			ts.Samples = append(ts.Samples, prompb.Sample{Timestamp: base.Add(time.Duration(i)*15*time.Second + offset).UnixMilli(), Value: float64(i) * step})
		}
		wr.Timeseries = append(wr.Timeseries, ts)
		raw, _ := wr.Marshal()
		code, _ := ic.do("POST", "/api/v1/write", "application/x-protobuf", snappy.Encode(nil, raw), map[string]string{"Content-Encoding": "snappy"})
		return code
	}
	if code := write(0, 30); code != 204 {
		t.Fatalf("write: %d", code)
	}
	q := url.Values{
		"query": {`sum(rate(req_total[2m]))`}, "start": {strconv.FormatInt(base.Add(3*time.Minute).Unix(), 10)},
		"end": {strconv.FormatInt(base.Add(9*time.Minute).Unix(), 10)}, "step": {"30"},
	}
	last := func() string {
		r := qc.get("/api/v1/query_range", q)
		vals := r["data"].(map[string]any)["result"].([]any)[0].(map[string]any)["values"].([]any)
		return vals[len(vals)-1].([]any)[1].(string)
	}
	first := last()
	// The first query published the write's marks (deferred until rows are
	// served), so the second recomputes; the third hits.
	for range 2 {
		if again := last(); again != first {
			t.Fatalf("repeat: %s vs %s", again, first)
		}
	}
	if h, p, _ := qry.PromQL.CacheStats(); h+p == 0 {
		t.Fatal("repeat did not hit the shared cache")
	}
	// A late write between existing samples changes the rate.
	if code := write(7*time.Second, 300); code != 204 {
		t.Fatalf("late write: %d", code)
	}
	if after := last(); after == first {
		t.Fatalf("cached result %s survived a late write", first)
	}
	// Redis gone: writes are still accepted, but rows whose marks cannot be
	// published are not served, so the query fails instead of answering
	// from a cache that may be stale. Once Redis is back, the pending
	// marks go out first and the late write shows.
	before := last()
	mr.Close()
	if code := write(11*time.Second, 3000); code != 204 {
		t.Fatalf("late write without Redis: %d, want 204", code)
	}
	if code, _ := qc.do("GET", "/api/v1/query_range?"+q.Encode(), "", nil, nil); code < 400 {
		t.Fatalf("query without Redis answered %d", code)
	}
	if err := mr.Restart(); err != nil {
		t.Fatal(err)
	}
	if after := last(); after == before {
		t.Fatalf("result %s unchanged after the late write once Redis was back", before)
	}
}
