// Package e2e runs black-box tests against a containerized obsd.
//
// The Taskfile tasks `e2e` and `e2e-large` build the image, start the stack
// with docker compose and run these tests. Everything skips unless
// OBS_E2E_ADDR is set, so `go test ./...` stays hermetic.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/grafana/loki/pkg/push"
	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// runID makes metric and label names unique per run so repeated e2e runs
// against a persistent stack cannot see each other's data.
var runID = fmt.Sprintf("%x", time.Now().UnixNano()&0xffffff)

type client struct {
	t       *testing.T
	url     string
	headers map[string]string
}

func (c *client) with(h map[string]string) *client {
	n := *c
	n.headers = h
	return &n
}

func stack(t *testing.T) *client {
	t.Helper()
	base := strings.TrimRight(os.Getenv("OBS_E2E_ADDR"), "/")
	if base == "" {
		t.Skip("OBS_E2E_ADDR not set; run via `task e2e` or `task e2e-large`")
	}
	c := &client{t: t, url: base}
	if code, body := c.raw("GET", "/ready", nil, "", nil, nil); code != 200 {
		t.Fatalf("obsd not ready at %s: %d %s", base, code, body)
	}
	return c
}

func (c *client) raw(method, path string, q url.Values, ct string, body []byte, extra map[string]string) (int, string) {
	c.t.Helper()
	u := c.url + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, u, rd)
	if err != nil {
		c.t.Fatal(err)
	}
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, u, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// get hits a Prometheus/Loki JSON endpoint and returns its "data" payload.
func (c *client) get(path string, q url.Values) any {
	c.t.Helper()
	code, body := c.raw("GET", path, q, "", nil, nil)
	if code != 200 {
		c.t.Fatalf("GET %s: status %d: %s", path, code, body)
	}
	var env struct {
		Status string          `json:"status"`
		Data   json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &env); err != nil {
		c.t.Fatalf("GET %s: %v: %s", path, err, body)
	}
	if env.Status != "success" {
		c.t.Fatalf("GET %s: %s", path, body)
	}
	var data any
	if err := json.Unmarshal(env.Data, &data); err != nil {
		c.t.Fatalf("GET %s: %v", path, err)
	}
	return data
}

// getJ hits a Jaeger endpoint and returns its "data" payload.
func (c *client) getJ(path string, q url.Values) any {
	c.t.Helper()
	code, body := c.raw("GET", path, q, "", nil, nil)
	if code != 200 {
		c.t.Fatalf("GET %s: status %d: %s", path, code, body)
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &env); err != nil {
		c.t.Fatalf("GET %s: %v: %s", path, err, body)
	}
	var data any
	if err := json.Unmarshal(env.Data, &data); err != nil {
		c.t.Fatalf("GET %s: %v", path, err)
	}
	return data
}

func (c *client) write(wr *prompb.WriteRequest) {
	c.t.Helper()
	raw, err := wr.Marshal()
	if err != nil {
		c.t.Fatal(err)
	}
	code, body := c.raw("POST", "/api/v1/write", nil, "application/x-protobuf",
		snappy.Encode(nil, raw), map[string]string{"Content-Encoding": "snappy"})
	if code != 204 {
		c.t.Fatalf("remote write: %d %s", code, body)
	}
}

// queryValue evaluates an instant query and returns its single value.
func (c *client) queryValue(query string, at time.Time) (float64, bool) {
	code, body := c.raw("GET", "/api/v1/query", url.Values{
		"query": {query}, "time": {strconv.FormatInt(at.Unix(), 10)},
	}, "", nil, nil)
	if code != 200 {
		return 0, false
	}
	var env struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Value []any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal([]byte(body), &env) != nil || env.Status != "success" || len(env.Data.Result) != 1 {
		return 0, false
	}
	v, err := strconv.ParseFloat(env.Data.Result[0].Value[1].(string), 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func eventually(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}

func anyList(v any) []any {
	l, _ := v.([]any)
	return l
}

func anyMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// ---- Prometheus: remote write, query APIs, flush, admin ------------------

func TestPromStack(t *testing.T) {
	c := stack(t)
	now := time.Now().Truncate(time.Second)
	base := now.Add(-2 * time.Second)
	counter := "e2e_req_" + runID + "_total"
	gauge := "e2e_temp_" + runID

	var wr prompb.WriteRequest
	ctr := prompb.TimeSeries{Labels: []prompb.Label{
		{Name: "__name__", Value: counter}, {Name: "job", Value: "e2e"}, {Name: "instance", Value: "i1"},
	}}
	for i := 0; i <= 8; i++ { // 9 samples, 30s apart, +30 per step: rate = 1/s
		ctr.Samples = append(ctr.Samples, prompb.Sample{
			Timestamp: base.Add(time.Duration(-8+i) * 30 * time.Second).UnixMilli(), Value: float64(i * 30),
		})
	}
	wr.Timeseries = append(wr.Timeseries, ctr,
		prompb.TimeSeries{
			Labels: []prompb.Label{{Name: "__name__", Value: gauge}, {Name: "job", Value: "e2e"}},
			Samples: []prompb.Sample{
				{Timestamp: base.Add(-time.Minute).UnixMilli(), Value: 21.5},
				{Timestamp: base.UnixMilli(), Value: 22},
			},
		})
	wr.Metadata = []prompb.MetricMetadata{{Type: prompb.MetricMetadata_COUNTER, MetricFamilyName: counter, Help: "e2e counter"}}
	c.write(&wr)

	at := base.Add(time.Second)
	if v, ok := c.queryValue("rate("+counter+"[2m])", at); !ok || v < 0.5 || v > 1.5 {
		t.Fatalf("rate = %v ok=%v, want ~1", v, ok)
	}
	if v, ok := c.queryValue(gauge, at); !ok || v != 22 {
		t.Fatalf("%s = %v ok=%v, want 22", gauge, v, ok)
	}

	// Range query over a grouping.
	data := c.get("/api/v1/query_range", url.Values{
		"query": {"sum by (job) (" + counter + ")"}, "step": {"1m"},
		"start": {strconv.FormatInt(now.Add(-10*time.Minute).Unix(), 10)},
		"end":   {strconv.FormatInt(now.Unix(), 10)},
	})
	res := anyList(anyMap(data)["result"])
	if len(res) != 1 {
		t.Fatalf("query_range result: %v", data)
	}
	if anyMap(anyMap(res[0])["metric"])["job"] != "e2e" || len(anyList(anyMap(res[0])["values"])) < 5 {
		t.Fatalf("query_range series: %v", res[0])
	}

	// Series, labels, label values, metadata.
	series := anyList(c.get("/api/v1/series", url.Values{"match[]": {`{job="e2e"}`}}))
	if len(series) != 2 {
		t.Fatalf("series: %v", series)
	}
	names := anyList(c.get("/api/v1/labels", nil))
	found := false
	for _, n := range names {
		if n == "job" {
			found = true
		}
	}
	if !found {
		t.Fatalf("labels missing job: %v", names)
	}
	vals := anyList(c.get("/api/v1/label/job/values", nil))
	found = false
	for _, v := range vals {
		if v == "e2e" {
			found = true
		}
	}
	if !found {
		t.Fatalf("label values missing e2e: %v", vals)
	}
	md := anyMap(c.get("/api/v1/metadata", url.Values{"metric": {counter}}))
	if m := anyList(md[counter]); len(m) == 0 || anyMap(m[0])["type"] != "counter" {
		t.Fatalf("metadata: %v", md)
	}

	// Error paths.
	if code, body := c.raw("GET", "/api/v1/query", url.Values{"query": {"sum("}}, "", nil, nil); code != 400 || !strings.Contains(body, "bad_data") {
		t.Fatalf("bad promql: %d %s", code, body)
	}
	if code, body := c.raw("POST", "/api/v1/write", nil, "application/x-protobuf;proto=io.prometheus.write.v2.Request", []byte("not-snappy"), nil); code != 400 {
		t.Fatalf("malformed remote write 2.0: %d %s", code, body)
	}

	// Flush to the lake and re-check: same answers from lake ∪ hot.
	if code, body := c.raw("POST", "/api/v1/admin/flush", nil, "", nil, nil); code != 204 {
		t.Fatalf("flush: %d %s", code, body)
	}
	if v, ok := c.queryValue("rate("+counter+"[2m])", at); !ok || v < 0.5 || v > 1.5 {
		t.Fatalf("rate after flush = %v ok=%v", v, ok)
	}
	_, lakeRaw := c.raw("GET", "/api/v1/status/lake", nil, "", nil, nil)
	var lake struct {
		Tables []struct {
			Table string  `json:"table"`
			Rows  float64 `json:"rows"`
		} `json:"tables"`
	}
	if err := json.Unmarshal([]byte(lakeRaw), &lake); err != nil {
		t.Fatalf("status/lake: %v: %s", err, lakeRaw)
	}
	rows := 0.0
	for _, tb := range lake.Tables {
		if tb.Table == "metrics_samples" {
			rows = tb.Rows
		}
	}
	if rows == 0 {
		t.Fatalf("lake stats show no metrics_samples rows: %s", lakeRaw)
	}
	code, metrics := c.raw("GET", "/metrics", nil, "", nil, nil)
	if code != 200 || !strings.Contains(metrics, "obsd_ingested_samples_total") || !strings.Contains(metrics, "obsd_flushes_total") {
		t.Fatalf("self metrics: %d %.200s", code, metrics)
	}

	// Tenant isolation.
	other := anyList(c.with(map[string]string{"X-Scope-OrgID": "e2e-nobody"}).get("/api/v1/series", url.Values{"match[]": {`{job="e2e"}`}}))
	if len(other) != 0 {
		t.Fatalf("tenant isolation broken: %v", other)
	}
}

func TestRemoteWriteV2(t *testing.T) {
	c := stack(t)
	now := time.Now().Truncate(time.Second)
	metric := "e2e_rw2_" + runID

	req := &writev2.Request{
		Symbols: []string{
			"",
			"__name__", metric,
			"job", "e2e-rw2",
			"RW2 test gauge", "requests",
		},
		Timeseries: []writev2.TimeSeries{
			{
				LabelsRefs: []uint32{1, 2, 3, 4},
				Samples: []writev2.Sample{
					{Timestamp: now.UnixMilli(), Value: 123.5},
				},
				Metadata: writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_GAUGE,
					HelpRef: 5,
					UnitRef: 6,
				},
			},
		},
	}
	raw, err := req.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	body := snappy.Encode(nil, raw)
	code, respBody := c.raw("POST", "/api/v1/write", nil,
		"application/x-protobuf;proto=io.prometheus.write.v2.Request",
		body,
		map[string]string{
			"Content-Encoding":                  "snappy",
			"X-Prometheus-Remote-Write-Version": "2.0.0",
		})
	if code != http.StatusNoContent {
		t.Fatalf("RW 2.0 write: %d %s", code, respBody)
	}
	if v, ok := c.queryValue(metric, now.Add(time.Second)); !ok || v != 123.5 {
		t.Fatalf("RW 2.0 query %s = %v ok=%v, want 123.5", metric, v, ok)
	}
	meta := anyMap(c.get("/api/v1/metadata", url.Values{"metric": {metric}}))
	if len(anyList(meta[metric])) == 0 {
		t.Fatalf("RW 2.0 metadata missing for %s: %v", metric, meta)
	}
}

// ---- OTLP in (gRPC traces, HTTP logs) and the Jaeger API ------------------

func TestRemoteWriteNativeHistograms(t *testing.T) {
	c := stack(t)
	now := time.Now().Truncate(time.Second)
	name := "e2e_nh_" + runID
	floatName := name + "_float"
	ih := &histogram.Histogram{
		Schema:          0,
		Count:           2,
		Sum:             3.5,
		ZeroThreshold:   0.001,
		ZeroCount:       1,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 1}},
		PositiveBuckets: []int64{1},
	}
	fh := &histogram.FloatHistogram{
		Schema:          1,
		Count:           3,
		Sum:             4.5,
		ZeroThreshold:   0.002,
		ZeroCount:       1,
		PositiveSpans:   []histogram.Span{{Offset: -1, Length: 2}},
		PositiveBuckets: []float64{1, 1},
	}
	nhcb := &histogram.FloatHistogram{
		Schema:          -53,
		Count:           6,
		Sum:             9.5,
		CustomValues:    []float64{0.1, 1, 10},
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 3}},
		PositiveBuckets: []float64{1, 2, 3},
	}
	wr := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{
		{
			Labels:     []prompb.Label{{Name: "__name__", Value: name}, {Name: "kind", Value: "int"}},
			Histograms: []prompb.Histogram{prompb.FromIntHistogram(now.UnixMilli(), ih)},
		},
		{
			Labels:     []prompb.Label{{Name: "__name__", Value: name}, {Name: "kind", Value: "float"}},
			Histograms: []prompb.Histogram{prompb.FromFloatHistogram(now.UnixMilli(), fh)},
		},
		{
			Labels:     []prompb.Label{{Name: "__name__", Value: name}, {Name: "kind", Value: "nhcb"}},
			Histograms: []prompb.Histogram{prompb.FromFloatHistogram(now.UnixMilli(), nhcb)},
		},
		{
			Labels:  []prompb.Label{{Name: "__name__", Value: floatName}, {Name: "job", Value: "e2e"}},
			Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 1}},
		},
	}}
	post := func(wr *prompb.WriteRequest) (int, string) {
		raw, err := wr.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return c.raw("POST", "/api/v1/write", nil, "application/x-protobuf",
			snappy.Encode(nil, raw), map[string]string{"Content-Encoding": "snappy"})
	}
	code, body := post(&wr)
	if code != http.StatusNoContent {
		t.Fatalf("remote write with native histograms: %d %s, want 204", code, body)
	}
	series := anyList(c.get("/api/v1/series", url.Values{
		"match[]": {"{__name__=~\"" + name + ".*\"}"},
		"start":   {strconv.FormatInt(now.Add(-time.Minute).Unix(), 10)},
		"end":     {strconv.FormatInt(now.Add(time.Minute).Unix(), 10)},
	}))
	if len(series) != 4 {
		t.Fatalf("series after histogram write: %v, want the histogram and float series", series)
	}
	if v, ok := c.queryValue("{"+`__name__="`+floatName+`"`+"}", now); !ok || v != 1 {
		t.Fatalf("float series in the same request was not written: %v %v", v, ok)
	}

	// An invalid histogram rejects the request and names the series.
	bad := &histogram.FloatHistogram{Schema: 0, Count: -1, Sum: 1}
	code, body = post(&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels:     []prompb.Label{{Name: "__name__", Value: name + "_bad"}},
		Histograms: []prompb.Histogram{prompb.FromFloatHistogram(now.UnixMilli(), bad)},
	}}})
	if code != http.StatusBadRequest || !strings.Contains(body, name+"_bad") || !strings.Contains(body, "invalid native histogram") {
		t.Fatalf("invalid histogram: %d %s, want 400 naming the series", code, body)
	}
}

func TestOTLPAndJaeger(t *testing.T) {
	c := stack(t)
	grpcAddr := os.Getenv("OBS_E2E_OTLP_GRPC")
	if grpcAddr == "" {
		t.Skip("OBS_E2E_OTLP_GRPC not set")
	}
	now := time.Now()
	tid := pcommon.TraceID(mkTraceID())
	parentID := pcommon.SpanID(mkSpanID())
	childID := pcommon.SpanID(mkSpanID())

	td := ptrace.NewTraces()
	web := td.ResourceSpans().AppendEmpty()
	web.Resource().Attributes().PutStr("service.name", "web")
	p := web.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	p.SetTraceID(tid)
	p.SetSpanID(parentID)
	p.SetName("GET /pay")
	p.SetKind(ptrace.SpanKindClient)
	p.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(-250 * time.Millisecond)))
	p.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(-50 * time.Millisecond)))
	p.Attributes().PutStr("http.route", "/pay")

	api := td.ResourceSpans().AppendEmpty()
	api.Resource().Attributes().PutStr("service.name", "api")
	ch := api.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	ch.SetTraceID(tid)
	ch.SetSpanID(childID)
	ch.SetParentSpanID(parentID)
	ch.SetName("POST /pay")
	ch.SetKind(ptrace.SpanKindServer)
	ch.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(-100 * time.Millisecond)))
	ch.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(-50 * time.Millisecond)))
	ch.Attributes().PutStr("http.route", "/pay")
	ch.Status().SetCode(ptrace.StatusCodeError)
	ch.Status().SetMessage("insufficient funds")
	ev := ch.Events().AppendEmpty()
	ev.SetTimestamp(pcommon.NewTimestampFromTime(now.Add(-60 * time.Millisecond)))
	ev.SetName("exception")
	ev.Attributes().PutStr("exception.type", "PaymentError")

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := ptraceotlp.NewGRPCClient(conn).Export(context.Background(), ptraceotlp.NewExportRequestFromTraces(td)); err != nil {
		t.Fatalf("otlp grpc export: %v", err)
	}

	// OTLP/HTTP JSON log carrying the same trace id.
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "api")
	lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	lr.SetTimestamp(pcommon.NewTimestampFromTime(now))
	lr.SetSeverityText("ERROR")
	lr.SetTraceID(tid)
	lr.SetSpanID(childID)
	lr.Body().SetStr("payment failed order=123")
	jb, _ := plogotlp.NewExportRequestFromLogs(ld).MarshalJSON()
	if code, body := c.raw("POST", "/otlp/v1/logs", nil, "application/json", jb, nil); code != 200 {
		t.Fatalf("otlp logs: %d %s", code, body)
	}

	// Jaeger API.
	svcs := anyList(c.getJ("/jaeger/api/services", nil))
	has := func(list []any, want string) bool {
		for _, v := range list {
			if v == want {
				return true
			}
		}
		return false
	}
	if !has(svcs, "web") || !has(svcs, "api") {
		t.Fatalf("services: %v", svcs)
	}
	ops := anyList(c.getJ("/jaeger/api/services/api/operations", nil))
	if !has(ops, "POST /pay") {
		t.Fatalf("operations: %v", ops)
	}

	trace := anyMap(anyList(c.getJ("/jaeger/api/traces/"+tid.String(), nil))[0])
	spans := anyList(trace["spans"])
	if len(spans) != 2 {
		t.Fatalf("spans: %v", trace)
	}
	for _, s := range spans {
		jsp := anyMap(s)
		if jsp["spanID"] != childID.String() {
			continue
		}
		refs := anyList(jsp["references"])
		if len(refs) == 0 || anyMap(refs[0])["refType"] != "CHILD_OF" || anyMap(refs[0])["spanID"] != parentID.String() {
			t.Fatalf("child references: %v", refs)
		}
		tag := func(k string) (any, bool) {
			for _, tg := range anyList(jsp["tags"]) {
				if anyMap(tg)["key"] == k {
					return anyMap(tg)["value"], true
				}
			}
			return nil, false
		}
		if v, ok := tag("error"); !ok || v != true {
			t.Fatalf("error tag: %v", jsp["tags"])
		}
		if logs := anyList(jsp["logs"]); len(logs) == 0 || anyMap(anyList(anyMap(logs[0])["fields"])[0])["value"] != "exception" {
			t.Fatalf("span events as logs: %v", jsp["logs"])
		}
	}

	// Search: tags filter, minDuration inclusive and exclusive.
	found := anyList(c.getJ("/jaeger/api/traces", url.Values{
		"service": {"api"}, "tags": {`{"http.route":"/pay"}`},
	}))
	if len(found) == 0 || anyMap(found[0])["traceID"] != tid.String() {
		t.Fatalf("tag search: %v", found)
	}
	if got := anyList(c.getJ("/jaeger/api/traces", url.Values{"service": {"web"}, "minDuration": {"150ms"}})); len(got) != 1 {
		t.Fatalf("minDuration 150ms on web: %v", got)
	}
	if got := anyList(c.getJ("/jaeger/api/traces", url.Values{"service": {"api"}, "minDuration": {"150ms"}})); len(got) != 0 {
		t.Fatalf("minDuration 150ms on api should not match: %v", got)
	}

	// Service graph.
	deps := anyList(c.getJ("/jaeger/api/dependencies", nil))
	depOK := false
	for _, d := range deps {
		m := anyMap(d)
		if m["parent"] == "web" && m["child"] == "api" && m["callCount"].(float64) >= 1 {
			depOK = true
		}
	}
	if !depOK {
		t.Fatalf("dependencies: %v", deps)
	}

	// Log <-> trace correlation: the log stream carries the trace id.
	q := url.Values{
		"query": {`{service_name="api"} |= "payment"`},
		"start": {strconv.FormatInt(now.Add(-time.Minute).UnixNano(), 10)},
		"end":   {strconv.FormatInt(now.Add(time.Minute).UnixNano(), 10)},
	}
	streams := anyList(anyMap(c.get("/loki/api/v1/query_range", q))["result"])
	if len(streams) == 0 || anyMap(anyMap(streams[0])["stream"])["trace_id"] != tid.String() {
		t.Fatalf("log/trace correlation: %v", streams)
	}
}

func mkTraceID() (b [16]byte) {
	ts := time.Now().UnixNano()
	for i := 0; i < 16; i++ {
		b[i] = byte(ts >> (uint(i%8) * 8))
		if i == 0 {
			b[i] |= 0x01 // avoid leading zero bytes dropping out of hex ids
		}
	}
	return b
}

func mkSpanID() (b [8]byte) {
	id := mkTraceID()
	copy(b[:], id[:8])
	return b
}

// ---- Loki push (protobuf+snappy, JSON) and the Loki API -------------------

func TestLokiStack(t *testing.T) {
	c := stack(t)
	now := time.Now()
	job := "e2elog-" + runID

	var infos, errs []push.Entry
	for i := 0; i < 5; i++ {
		infos = append(infos, push.Entry{Timestamp: now.Add(time.Duration(-60+i) * time.Second), Line: fmt.Sprintf("level=info msg=order id=%d", i)})
	}
	for i := 0; i < 2; i++ {
		errs = append(errs, push.Entry{Timestamp: now.Add(time.Duration(-30+i) * time.Second), Line: fmt.Sprintf("level=error msg=boom id=%d", i)})
	}
	req := push.PushRequest{Streams: []push.Stream{
		{Labels: fmt.Sprintf(`{job=%q, level=%q}`, job, "info"), Entries: infos},
		{Labels: fmt.Sprintf(`{job=%q, level=%q}`, job, "error"), Entries: errs},
	}}
	body, err := req.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if code, b := c.raw("POST", "/loki/api/v1/push", nil, "application/x-protobuf",
		snappy.Encode(nil, body), map[string]string{"Content-Encoding": "snappy"}); code != 204 {
		t.Fatalf("loki protobuf push: %d %s", code, b)
	}

	// JSON push + a malformed one.
	lp := fmt.Sprintf(`{"streams":[{"stream":{"job":"batch-%s"},"values":[["%d","level=warn msg=slow"]]}]}`, runID, now.UnixNano())
	if code, b := c.raw("POST", "/loki/api/v1/push", nil, "application/json", []byte(lp), nil); code != 204 {
		t.Fatalf("loki json push: %d %s", code, b)
	}
	if code, _ := c.raw("POST", "/loki/api/v1/push", nil, "application/json", []byte("{oops"), nil); code != 400 {
		t.Fatalf("malformed push should 400, got %d", code)
	}

	window := func(extra url.Values) url.Values {
		q := url.Values{
			"start": {strconv.FormatInt(now.Add(-5*time.Minute).UnixNano(), 10)},
			"end":   {strconv.FormatInt(now.Add(time.Minute).UnixNano(), 10)},
		}
		for k, v := range extra {
			q[k] = v
		}
		return q
	}

	// Line filters, limits and direction.
	qr := window(url.Values{"query": []string{`{job="` + job + `"} |= "order"`}, "limit": {"10"}})
	streams := anyList(anyMap(c.get("/loki/api/v1/query_range", qr))["result"])
	if n := countLines(t, streams); n != 5 {
		t.Fatalf("line filter: %d lines in %v", n, streams)
	}
	qr = window(url.Values{"query": []string{`{job="` + job + `"}`}, "limit": {"2"}})
	streams = anyList(anyMap(c.get("/loki/api/v1/query_range", qr))["result"])
	if n := countLines(t, streams); n != 2 {
		t.Fatalf("limit: %d lines", n)
	}
	qr = window(url.Values{"query": []string{`{job="` + job + `"} |= "order"`}, "direction": {"forward"}, "limit": {"10"}})
	streams = anyList(anyMap(c.get("/loki/api/v1/query_range", qr))["result"])
	if first, last, ok := firstLastLines(streams); !ok || first >= last {
		t.Fatalf("forward ordering: first %d last %d", first, last)
	}

	// Parser + label filter.
	qr = window(url.Values{"query": []string{`{job="` + job + `"} | logfmt | id > 3`}, "limit": {"10"}})
	streams = anyList(anyMap(c.get("/loki/api/v1/query_range", qr))["result"])
	if n := countLines(t, streams); n != 1 {
		t.Fatalf("logfmt filter: %d lines in %v", n, streams)
	}

	// Metric query (instant).
	data := anyMap(c.get("/loki/api/v1/query", url.Values{
		"query": []string{`sum(count_over_time({job="` + job + `"} [10m]))`},
		"time":  {strconv.FormatInt(now.Unix(), 10)},
	}))
	res := anyList(data["result"])
	if len(res) != 1 || res[0].(map[string]any)["value"].([]any)[1].(string) != "7" {
		t.Fatalf("count_over_time: %v", data)
	}

	// Labels, series, index APIs.
	labels := anyList(c.get("/loki/api/v1/labels", window(nil)))
	if !contains(labels, "level") || !contains(labels, "service_name") {
		t.Fatalf("labels: %v", labels)
	}
	vals := anyList(c.get("/loki/api/v1/label/level/values", window(nil)))
	if !contains(vals, "info") || !contains(vals, "error") {
		t.Fatalf("level values: %v", vals)
	}
	q := window(url.Values{"match[]": []string{`{job="` + job + `"}`}})
	if s := anyList(c.get("/loki/api/v1/series", q)); len(s) != 2 {
		t.Fatalf("series: %v", s)
	}
	_, raw := c.raw("GET", "/loki/api/v1/index/stats", window(url.Values{"query": []string{`{job="` + job + `"}`}}), "", nil, nil)
	var st struct {
		Streams int64 `json:"streams"`
		Entries int64 `json:"entries"`
		Bytes   int64 `json:"bytes"`
	}
	if err := json.Unmarshal([]byte(raw), &st); err != nil || st.Streams != 2 || st.Entries != 7 || st.Bytes == 0 {
		t.Fatalf("index stats: err=%v %+v", err, st)
	}
	vq := window(url.Values{
		"query": []string{`{job="` + job + `"}`}, "interval": []string{"1h"}, "targetLabels": []string{"level"},
	})
	vol := anyList(anyMap(c.get("/loki/api/v1/index/volume_range", vq))["result"])
	if len(vol) != 2 {
		t.Fatalf("volume: %v", vol)
	}

	// Error path.
	if code, b := c.raw("GET", "/loki/api/v1/query_range", window(url.Values{"query": {"sum("}}), "", nil, nil); code != 400 {
		t.Fatalf("bad logql: %d %s", code, b)
	}

	// Tenant isolation.
	other := c.with(map[string]string{"X-Scope-OrgID": "e2e-nobody"})
	oq := window(url.Values{"query": []string{`{job="` + job + `"}`}, "limit": []string{"5"}})
	if s := anyList(anyMap(other.get("/loki/api/v1/query_range", oq))["result"]); len(s) != 0 {
		t.Fatalf("loki tenant isolation: %v", s)
	}
}

func matrixValueAt(data any, ts int64) (float64, bool) {
	result, _ := anyMap(data)["result"].([]any)
	for _, s := range result {
		values, _ := anyMap(s)["values"].([]any)
		for _, p := range values {
			pair, _ := p.([]any)
			if len(pair) != 2 {
				continue
			}
			var got int64
			switch raw := pair[0].(type) {
			case string:
				got, _ = strconv.ParseInt(raw, 10, 64)
			case float64:
				got = int64(raw)
			default:
				continue
			}
			if got != ts {
				continue
			}
			switch raw := pair[1].(type) {
			case string:
				v, err := strconv.ParseFloat(raw, 64)
				return v, err == nil
			case float64:
				return raw, true
			}
		}
	}
	return 0, false
}

func cacheHit(metrics string) bool {
	for _, line := range strings.Split(metrics, "\n") {
		if strings.HasPrefix(line, `obsd_promql_results_cache_total{outcome="hit"}`) {
			var v float64
			if _, err := fmt.Sscanf(line, `obsd_promql_results_cache_total{outcome="hit"} %f`, &v); err == nil && v > 0 {
				return true
			}
		}
	}
	return false
}

func countLines(t *testing.T, streams []any) int {
	t.Helper()
	n := 0
	for _, s := range streams {
		n += len(anyList(anyMap(s)["values"]))
	}
	return n
}

func firstLastLines(streams []any) (int64, int64, bool) {
	var first, last int64
	for _, s := range streams {
		for _, v := range anyList(anyMap(s)["values"]) {
			pair := anyList(v)
			if len(pair) != 2 {
				return 0, 0, false
			}
			ts, err := strconv.ParseInt(pair[0].(string), 10, 64)
			if err != nil {
				return 0, 0, false
			}
			if first == 0 || ts < first {
				first = ts
			}
			if ts > last {
				last = ts
			}
		}
	}
	return first, last, first != 0
}

func contains(list []any, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

// ---- Split-role topology (task e2e-large) ---------------------------------

func TestSplitRoles(t *testing.T) {
	queryBase := strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")
	if queryBase == "" {
		t.Skip("OBS_E2E_QUERY_ADDR not set; run via `task e2e-large`")
	}
	ing := stack(t)
	qry := &client{t: t, url: queryBase}
	if code, body := qry.raw("GET", "/ready", nil, "", nil, nil); code != 200 {
		t.Fatalf("query node not ready: %d %s", code, body)
	}
	for _, path := range []string{"/api/v1/write", "/loki/api/v1/push", "/api/v1/admin/flush", "/api/v1/admin/compact"} {
		if code, _ := qry.raw("POST", path, nil, "", nil, nil); code != http.StatusNotFound {
			t.Fatalf("unexpected query-node route %s: %d", path, code)
		}
	}
	if code, _ := ing.raw("GET", "/api/v1/query", nil, "", nil, nil); code != http.StatusNotFound {
		t.Fatalf("unexpected query route on ingester: %d", code)
	}
	now := time.Now()
	name := "e2e_split_" + runID + "_total"
	job := "e2esplit-" + runID

	var wr prompb.WriteRequest
	wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
		Labels: []prompb.Label{{Name: "__name__", Value: name}, {Name: "job", Value: "e2e"}},
		Samples: []prompb.Sample{
			{Timestamp: now.Add(-2 * time.Second).UnixMilli(), Value: 1},
			{Timestamp: now.Add(-1 * time.Second).UnixMilli(), Value: 2},
			{Timestamp: now.UnixMilli(), Value: 3},
		},
	})
	ing.write(&wr)
	lp := fmt.Sprintf(`{"streams":[{"stream":{"job":"%s"},"values":[["%d","flush me across roles"]]}]}`, job, now.UnixNano())
	if code, b := ing.raw("POST", "/loki/api/v1/push", nil, "application/json", []byte(lp), nil); code != 204 {
		t.Fatalf("loki push: %d %s", code, b)
	}

	// The query node sees data only after the ingest node flushed it — unless
	// hot reads are on (OBSD_INGESTER_URLS), which this opt-in check proves
	// before the 10s split flush interval can fire.
	if os.Getenv("OBS_E2E_HOT_READS") == "1" {
		eventually(t, 3*time.Second, "metrics on the query node before the ingester flush", func() bool {
			v, ok := qry.queryValue(name, now.Add(time.Second))
			return ok && v == 3
		})
		eventually(t, 3*time.Second, "logs on the query node before the ingester flush", func() bool {
			q := url.Values{
				"query": []string{`{job="` + job + `"}`}, "limit": {"5"},
				"start": {strconv.FormatInt(now.Add(-time.Minute).UnixNano(), 10)},
				"end":   {strconv.FormatInt(now.Add(time.Minute).UnixNano(), 10)},
			}
			return countLines(t, anyList(anyMap(qry.get("/loki/api/v1/query_range", q))["result"])) == 1
		})
	}
	// The query node sees data only after the ingest node flushed it.
	eventually(t, 90*time.Second, "metrics on the query node", func() bool {
		v, ok := qry.queryValue(name, now.Add(time.Second))
		return ok && v == 3
	})
	// This exercises label removal, mutation and grouping against the actual
	// Postgres-backed catalog; a plain vector selector never binds those expressions.
	q := `sum by (copied) (label_join(max_over_time(` + name + `[30s]), "copied", "", "job"))`
	if v, ok := qry.queryValue(q, now.Add(time.Second)); !ok || v != 3 {
		t.Fatalf("split grouped query %s: got %v (ok=%v), want 3", q, v, ok)
	}
	eventually(t, 90*time.Second, "logs on the query node", func() bool {
		q := url.Values{
			"query": []string{`{job="` + job + `"}`}, "limit": {"5"},
			"start": {strconv.FormatInt(now.Add(-time.Minute).UnixNano(), 10)},
			"end":   {strconv.FormatInt(now.Add(time.Minute).UnixNano(), 10)},
		}
		return countLines(t, anyList(anyMap(qry.get("/loki/api/v1/query_range", q))["result"])) == 1
	})

	// Shared Redis results cache: a cached range result must be discarded when
	// an ingester writes a late sample into its window (OBS_E2E_REDIS_CACHE).
	if os.Getenv("OBS_E2E_REDIS_CACHE") == "1" {
		base := now.Add(-20 * time.Minute).Truncate(time.Minute)
		cname := "e2e_cache_" + runID + "_total"
		write := func(at time.Time, v float64) {
			var wr prompb.WriteRequest
			wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
				Labels:  []prompb.Label{{Name: "__name__", Value: cname}, {Name: "job", Value: "e2e"}},
				Samples: []prompb.Sample{{Timestamp: at.UnixMilli(), Value: v}},
			})
			ing.write(&wr)
		}
		write(base, 1)
		write(base.Add(10*time.Minute), 1)
		q := url.Values{
			"query": {cname},
			"start": {strconv.FormatInt(base.Unix(), 10)},
			"end":   {strconv.FormatInt(base.Add(10*time.Minute).Unix(), 10)},
			"step":  {"60"},
		}
		// The first query publishes the ingester's marks for the old initial
		// samples; the next one re-caches with the post-publication sequence,
		// and the third is a full hit.
		var second any
		for i := 0; i < 3; i++ {
			second = anyMap(qry.get("/api/v1/query_range", q))
		}
		if v, ok := matrixValueAt(second, base.Add(3*time.Minute).Unix()); !ok || v != 1 {
			t.Fatalf("cached range before the late write: %v %v", v, ok)
		}
		// A repeated range query must have hit the shared cache.
		_, metricsRaw := qry.raw("GET", "/metrics", nil, "", nil, nil)
		if !cacheHit(metricsRaw) {
			t.Fatalf("second range query did not hit the results cache:\n%s", metricsRaw)
		}
		t.Log("shared Redis results cache hit confirmed")
		// A sample older than the 5m horizon, inside the cached window.
		write(base.Add(3*time.Minute), 9)
		eventually(t, 10*time.Second, "late write invalidates the shared cache", func() bool {
			data := anyMap(qry.get("/api/v1/query_range", q))
			v, ok := matrixValueAt(data, base.Add(3*time.Minute).Unix())
			return ok && v == 9
		})
		t.Log("late write invalidated the cached window")
	}

	// Isolation holds on the query node too.
	other := qry.with(map[string]string{"X-Scope-OrgID": "e2e-nobody"})
	if s := anyList(other.get("/api/v1/series", url.Values{"match[]": {"{__name__=\"" + name + "\"}"}})); len(s) != 0 {
		t.Fatalf("query-node tenant isolation: %v", s)
	}
}
