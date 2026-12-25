package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

type client struct {
	t   *testing.T
	url string
}

func (c *client) do(method, path, ct string, body []byte, hdr map[string]string) (int, []byte) {
	c.t.Helper()
	req, _ := http.NewRequest(method, c.url+path, bytes.NewReader(body))
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	req.Header.Set("X-Scope-OrgID", "acme")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func (c *client) get(path string, params url.Values) map[string]any {
	c.t.Helper()
	code, b := c.do("GET", path+"?"+params.Encode(), "", nil, nil)
	if code != 200 {
		c.t.Fatalf("GET %s: %d %s", path, code, b)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		c.t.Fatalf("GET %s: %v: %s", path, err, b)
	}
	return out
}

func TestEndToEnd(t *testing.T) {
	cfg := testutil.Config(t)
	srv, err := server.New(context.Background(), cfg, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Store.Close(context.Background())
	hs := httptest.NewServer(srv.Handler())
	defer hs.Close()
	c := &client{t: t, url: hs.URL}
	now := time.Now().Truncate(time.Second)

	// Prometheus remote write: a counter over 5 minutes.
	var wr prompb.WriteRequest
	ts := prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "req_total"}, {Name: "job", Value: "api"}}}
	for i := 0; i <= 20; i++ {
		ts.Samples = append(ts.Samples, prompb.Sample{Timestamp: now.Add(time.Duration(i-20) * 15 * time.Second).UnixMilli(), Value: float64(i * 30)})
	}
	wr.Timeseries = append(wr.Timeseries, ts)
	raw, _ := wr.Marshal()
	if code, b := c.do("POST", "/api/v1/write", "application/x-protobuf", snappy.Encode(nil, raw), map[string]string{"Content-Encoding": "snappy"}); code != 204 {
		t.Fatalf("remote write: %d %s", code, b)
	}

	// OTLP/HTTP traces (protobuf) and logs (JSON).
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "shop")
	sp := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	tid := pcommon.TraceID([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	sp.SetTraceID(tid)
	sp.SetSpanID(pcommon.SpanID([8]byte{1, 1, 1, 1, 1, 1, 1, 1}))
	sp.SetName("GET /cart")
	sp.SetKind(ptrace.SpanKindServer)
	sp.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(-time.Second)))
	sp.SetEndTimestamp(pcommon.NewTimestampFromTime(now))
	sp.Attributes().PutStr("http.route", "/cart")
	body, _ := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
	if code, b := c.do("POST", "/otlp/v1/traces", "application/x-protobuf", body, nil); code != 200 {
		t.Fatalf("otlp traces: %d %s", code, b)
	}
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "shop")
	for i := 0; i < 3; i++ {
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.SetTimestamp(pcommon.NewTimestampFromTime(now.Add(time.Duration(-i) * time.Second)))
		lr.SetSeverityText("ERROR")
		lr.SetTraceID(tid)
		lr.Body().SetStr(fmt.Sprintf("checkout failed attempt=%d", i))
	}
	jb, _ := plogotlp.NewExportRequestFromLogs(ld).MarshalJSON()
	if code, b := c.do("POST", "/otlp/v1/logs", "application/json", jb, nil); code != 200 {
		t.Fatalf("otlp logs: %d %s", code, b)
	}
	// Loki push (JSON).
	lp := fmt.Sprintf(`{"streams":[{"stream":{"job":"batch"},"values":[["%d","level=warn msg=slow"]]}]}`, now.UnixNano())
	if code, b := c.do("POST", "/loki/api/v1/push", "application/json", []byte(lp), nil); code != 204 {
		t.Fatalf("loki push: %d %s", code, b)
	}

	// Half the checks run before a flush, half after.
	check := func() {
		r := c.get("/api/v1/query", url.Values{"query": {`rate(req_total[2m])`}, "time": {strconv.FormatInt(now.Unix(), 10)}})
		res := r["data"].(map[string]any)["result"].([]any)
		if len(res) != 1 {
			t.Fatalf("rate result: %v", r)
		}
		v, _ := strconv.ParseFloat(res[0].(map[string]any)["value"].([]any)[1].(string), 64)
		if v < 1.99 || v > 2.01 {
			t.Fatalf("rate = %v, want 2", v)
		}
		r = c.get("/api/v1/series", url.Values{"match[]": {`{job="api"}`}})
		if n := len(r["data"].([]any)); n != 1 {
			t.Fatalf("series: %v", r)
		}
		r = c.get("/loki/api/v1/query_range", url.Values{"query": {`{service_name="shop"} |= "failed"`}, "start": {strconv.FormatInt(now.Add(-time.Minute).UnixNano(), 10)}, "end": {strconv.FormatInt(now.Add(time.Second).UnixNano(), 10)}})
		streams := r["data"].(map[string]any)["result"].([]any)
		n := 0
		for _, s := range streams {
			n += len(s.(map[string]any)["values"].([]any))
			if s.(map[string]any)["stream"].(map[string]any)["trace_id"] != tid.String() {
				t.Fatalf("trace_id metadata missing: %v", s)
			}
		}
		if n != 3 {
			t.Fatalf("log lines: %d (%v)", n, r)
		}
		r = c.get("/loki/api/v1/query", url.Values{"query": {`sum(count_over_time({job="batch"} | logfmt | level="warn" [5m]))`}, "time": {strconv.FormatInt(now.Add(time.Second).Unix(), 10)}})
		if res := r["data"].(map[string]any)["result"].([]any); len(res) != 1 {
			t.Fatalf("loki metric: %v", r)
		}
		r = c.get("/jaeger/api/traces/"+tid.String(), nil)
		tr := r["data"].([]any)[0].(map[string]any)
		if len(tr["spans"].([]any)) != 1 {
			t.Fatalf("trace: %v", r)
		}
		r = c.get("/api/services", nil)
		if !strings.Contains(fmt.Sprint(r["data"]), "shop") {
			t.Fatalf("services: %v", r)
		}
	}
	check()
	if code, b := c.do("POST", "/api/v1/admin/flush", "", nil, nil); code != 204 {
		t.Fatalf("flush: %d %s", code, b)
	}
	check()
	// Another tenant sees nothing.
	req, _ := http.NewRequest("GET", hs.URL+"/api/v1/query?query=req_total", nil)
	req.Header.Set("X-Scope-OrgID", "other")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(b), `"result":[]`) {
		t.Fatalf("tenant isolation: %s", b)
	}
	// Errors use the Prometheus error envelope.
	code, eb := c.do("GET", "/api/v1/query?query=sum(", "", nil, nil)
	if code != 400 || !strings.Contains(string(eb), "bad_data") {
		t.Fatalf("bad query: %d %s", code, eb)
	}
}
