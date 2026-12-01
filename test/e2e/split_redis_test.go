package e2e

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

func TestSplitLokiMetadataForm(t *testing.T) {
	if os.Getenv("OBS_E2E_SPLIT_REDIS") != "1" {
		t.Skip("run via task test:e2e-redis")
	}
	addr := strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")
	if addr == "" {
		t.Fatal("OBS_E2E_QUERY_ADDR is required")
	}
	ing := stack(t)
	qry := &client{t: t, url: addr}
	now := time.Now()
	job := "split-meta-" + runID
	payload := fmt.Sprintf(`{"streams":[{"stream":{"job":%q,"level":"alpha"},"values":[["%d","one"]]},{"stream":{"job":%q,"level":"beta"},"values":[["%d","two"]]}]}`, job, now.UnixNano(), job, now.UnixNano())
	if code, body := ing.raw("POST", "/loki/api/v1/push", nil, "application/json", []byte(payload), nil); code != 204 {
		t.Fatalf("push: %d %s", code, body)
	}
	base := url.Values{
		"start":        {strconv.FormatInt(now.Add(-time.Minute).UnixNano(), 10)},
		"end":          {strconv.FormatInt(now.Add(time.Minute).UnixNano(), 10)},
		"query":        {fmt.Sprintf(`{job=%q}`, job)},
		"targetLabels": {"level"},
		"limit":        {"10"},
	}
	first := fmt.Sprintf(`{job=%q,level="alpha"}`, job)
	second := fmt.Sprintf(`{job=%q,level="beta"}`, job)
	for _, path := range []string{
		"/loki/api/v1/labels", "/loki/api/v1/label", "/loki/api/v1/label/level/values",
		"/loki/api/v1/series", "/loki/api/v1/index/stats", "/loki/api/v1/index/volume",
		"/loki/api/v1/index/volume_range", "/loki/api/v1/detected_labels",
		"/loki/api/v1/detected_fields", "/loki/api/v1/patterns",
		"/loki/api/v1/status/buildinfo", "/loki/api/v1/drilldown-limits",
	} {
		t.Run(path, func(t *testing.T) {
			getParams := url.Values{}
			for k, values := range base {
				getParams[k] = append([]string(nil), values...)
			}
			form := url.Values{}
			for k, values := range base {
				form[k] = append([]string(nil), values...)
			}
			postURL := url.Values{"query": {`invalid(`}}
			if strings.HasSuffix(path, "/series") {
				getParams["match[]"] = []string{first, second}
				form["match[]"] = []string{first}
				postURL["match[]"] = []string{second}
			}
			var values [2]any
			for i, method := range []string{"GET", "POST"} {
				q, ct, body := getParams, "", []byte(nil)
				if method == "POST" {
					q, ct, body = postURL, "application/x-www-form-urlencoded", []byte(form.Encode())
				}
				code, response := qry.raw(method, path, q, ct, body, nil)
				if code != 200 {
					t.Fatalf("%s: %d %s", method, code, response)
				}
				if err := json.Unmarshal([]byte(response), &values[i]); err != nil {
					t.Fatalf("%s: %v %s", method, err, response)
				}
				if strings.Contains(path, "/index/volume") {
					// Equal-volume series can be returned in either order.
					data := anyMap(anyMap(values[i])["data"])
					if items, ok := data["result"].([]any); ok {
						sort.Slice(items, func(i, j int) bool {
							a, _ := json.Marshal(items[i])
							b, _ := json.Marshal(items[j])
							return string(a) < string(b)
						})
					}
				}
			}
			if !reflect.DeepEqual(values[0], values[1]) {
				t.Fatalf("GET=%v POST=%v", values[0], values[1])
			}
			if strings.HasSuffix(path, "/series") && len(anyList(anyMap(values[1])["data"])) != 2 {
				t.Fatalf("expected both repeated selectors: %v", values[1])
			}
			if strings.HasSuffix(path, "/label/level/values") {
				got := anyList(anyMap(values[1])["data"])
				if !contains(got, "alpha") || !contains(got, "beta") {
					t.Fatalf("expected both level values: %v", values[1])
				}
			}
		})
	}
}

func TestSplitLokiFormMethods(t *testing.T) {
	if os.Getenv("OBS_E2E_SPLIT_REDIS") != "1" {
		t.Skip("run via task test:e2e-redis")
	}
	addr := strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")
	if addr == "" {
		t.Fatal("OBS_E2E_QUERY_ADDR is required")
	}
	qry := &client{t: t, url: addr}
	selector := `{job="e2e_no_such_job"}`
	params := url.Values{"query": {selector}, "start": {"1700000000"}, "end": {"1700000120"}, "step": {"60"}, "time": {"1700000120"}}
	for _, path := range []string{"/loki/api/v1/format_query", "/loki/api/v1/query", "/loki/api/v1/query_range"} {
		t.Run(path, func(t *testing.T) {
			var data [2]any
			for i, method := range []string{"GET", "POST"} {
				q, ct, body := params, "", []byte(nil)
				if method == "POST" {
					q, ct, body = url.Values{"query": {"invalid("}}, "application/x-www-form-urlencoded", []byte(params.Encode())
				}
				code, response := qry.raw(method, path, q, ct, body, nil)
				if code != 200 {
					t.Fatalf("%s: %d %s", method, code, response)
				}
				var env struct {
					Status string `json:"status"`
					Data   any    `json:"data"`
				}
				if err := json.Unmarshal([]byte(response), &env); err != nil || env.Status != "success" {
					t.Fatalf("%s: %v %s", method, err, response)
				}
				data[i] = env.Data
				if m, ok := env.Data.(map[string]any); ok {
					// Execution timing differs across separate requests.
					delete(m, "stats")
				}
			}
			if !reflect.DeepEqual(data[0], data[1]) {
				t.Fatalf("GET=%v POST=%v", data[0], data[1])
			}
			if path == "/loki/api/v1/format_query" && data[1] != selector {
				t.Fatalf("form query did not take precedence: %v", data[1])
			}
		})
	}
}

func TestSplitPromReadMethods(t *testing.T) {
	if os.Getenv("OBS_E2E_SPLIT_REDIS") != "1" {
		t.Skip("run via task test:e2e-redis")
	}
	addr := strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")
	if addr == "" {
		t.Fatal("OBS_E2E_QUERY_ADDR is required")
	}
	qry := &client{t: t, url: addr}
	for _, path := range []string{
		"/api/v1/query_exemplars", "/api/v1/rules", "/api/v1/alerts", "/api/v1/targets",
		"/api/v1/status/buildinfo", "/api/v1/status/runtimeinfo", "/api/v1/status/flags", "/api/v1/status/config",
	} {
		t.Run(path, func(t *testing.T) {
			var results [2]map[string]any
			for i, method := range []string{"GET", "POST"} {
				code, body := qry.raw(method, path, nil, "application/x-www-form-urlencoded", nil, nil)
				if code != 200 {
					t.Fatalf("%s %s: %d %s", method, path, code, body)
				}
				if err := json.Unmarshal([]byte(body), &results[i]); err != nil {
					t.Fatal(err)
				}
				if results[i]["status"] != "success" {
					t.Fatalf("%s %s: %s", method, path, body)
				}
			}
			if !reflect.DeepEqual(results[0], results[1]) {
				t.Fatalf("GET %v != POST %v", results[0], results[1])
			}
		})
	}
}

func TestSplitLokiDrilldownLimits(t *testing.T) {
	if os.Getenv("OBS_E2E_SPLIT_REDIS") != "1" {
		t.Skip("run via task test:e2e-redis")
	}
	addr := strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")
	if addr == "" {
		t.Fatal("OBS_E2E_QUERY_ADDR is required")
	}
	qry := &client{t: t, url: addr}
	code, body := qry.raw("GET", "/loki/api/v1/drilldown-limits", nil, "", nil, nil)
	if code != 200 {
		t.Fatalf("drilldown-limits: %d %s", code, body)
	}
	var result map[string]any
	if err := json.Unmarshal([]byte(body), &result); err != nil {
		t.Fatal(err)
	}
	build := anyMap(qry.get("/api/v1/status/buildinfo", nil))
	version, ok := build["revision"].(string)
	if !ok || version == "" {
		t.Fatalf("buildinfo revision: %v", build)
	}
	expected := map[string]any{"limits": map[string]any{}, "version": version}
	if !reflect.DeepEqual(result, expected) {
		t.Fatalf("drilldown-limits got %v, want %v", result, expected)
	}
	t.Logf("drilldown-limits matches server revision %q", version)
}

func TestSplitQueryRangeMethods(t *testing.T) {
	if os.Getenv("OBS_E2E_SPLIT_REDIS") != "1" {
		t.Skip("run via task test:e2e-redis")
	}
	addr := strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")
	if addr == "" {
		t.Fatal("OBS_E2E_QUERY_ADDR is required")
	}
	qry := &client{t: t, url: addr}
	params := url.Values{"query": {"vector(7)"}, "start": {"1700000000"}, "end": {"1700000120"}, "step": {"60"}}
	decode := func(code int, body string) any {
		t.Helper()
		if code != 200 {
			t.Fatalf("query_range status=%d body=%s", code, body)
		}
		var v map[string]any
		if err := json.Unmarshal([]byte(body), &v); err != nil {
			t.Fatal(err)
		}
		if v["status"] != "success" {
			t.Fatalf("query_range: %s", body)
		}
		return v["data"]
	}
	code, body := qry.raw("GET", "/api/v1/query_range", params, "", nil, nil)
	want := decode(code, body)
	// A conflicting URL query checks Go's form-body precedence as well.
	code, body = qry.raw("POST", "/api/v1/query_range", url.Values{"query": {"vector(99)"}}, "application/x-www-form-urlencoded", []byte(params.Encode()), nil)
	got := decode(code, body)
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("GET and POST differ: GET=%v POST=%v", want, got)
	}
	value, ok := matrixValueAt(got, 1700000000)
	if !ok || value != 7 {
		t.Fatalf("unexpected POST result: value=%v present=%v", value, ok)
	}
	t.Log("GET and form POST match; form query takes precedence")
}

// TestSplitRedisCache is opt-in: split_redis.py starts fresh real services
// (ingester, querier, Redis, Postgres, RustFS) and supplies loopback-only
// endpoints.
func TestSplitRedisCache(t *testing.T) {
	if os.Getenv("OBS_E2E_SPLIT_REDIS") != "1" {
		t.Skip("run via task test:e2e-redis")
	}
	ing := stack(t)
	queryAddr := strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")
	if queryAddr == "" {
		t.Fatal("OBS_E2E_QUERY_ADDR is required")
	}
	qry := &client{t: t, url: queryAddr}
	base := time.Now().Add(-20 * time.Minute).Truncate(time.Minute)
	name := "e2e_split_cache_" + runID + "_total"
	write := func(at time.Time, value float64) {
		ing.write(&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: name}, {Name: "job", Value: "split"}},
			Samples: []prompb.Sample{{Timestamp: at.UnixMilli(), Value: value}},
		}}})
	}
	write(base, 1)
	write(base.Add(10*time.Minute), 1)
	params := url.Values{
		"query": {name}, "start": {strconv.FormatInt(base.Unix(), 10)},
		"end": {strconv.FormatInt(base.Add(10*time.Minute).Unix(), 10)}, "step": {"60"},
	}
	hits := func() float64 {
		code, metrics := qry.raw("GET", "/metrics", nil, "", nil, nil)
		if code != 200 {
			t.Fatalf("metrics: %d %s", code, metrics)
		}
		for _, line := range strings.Split(metrics, "\n") {
			var count float64
			if _, err := fmt.Sscanf(line, `obsd_promql_results_cache_total{outcome="hit"} %f`, &count); err == nil {
				return count
			}
		}
		t.Fatal("missing results-cache hit metric")
		return 0
	}
	before := hits()
	for i := 0; i < 3; i++ {
		data := qry.get("/api/v1/query_range", params)
		if value, ok := matrixValueAt(data, base.Add(3*time.Minute).Unix()); !ok || value != 1 {
			t.Fatalf("initial result: value=%v present=%v", value, ok)
		}
	}
	if after := hits(); after <= before {
		t.Fatalf("expected a new cache hit: before=%v after=%v", before, after)
	}
	t.Log("real Redis cache hit confirmed")
	write(base.Add(3*time.Minute), 9)
	eventually(t, 10*time.Second, "late write invalidates the shared cache", func() bool {
		value, ok := matrixValueAt(qry.get("/api/v1/query_range", params), base.Add(3*time.Minute).Unix())
		return ok && value == 9
	})
	t.Log("late write invalidated cached range")
}

// Runs against the querier.
// The two spans distinguish a 24-hour window from both a 1-hour and an
// unbounded window without depending on the exact current time.
func TestSplitJaegerDefaultWindow(t *testing.T) {
	if os.Getenv("OBS_E2E_SPLIT_REDIS") != "1" {
		t.Skip("run via task test:e2e-redis")
	}
	ing := stack(t)
	qry := &client{t: t, url: strings.TrimRight(os.Getenv("OBS_E2E_QUERY_ADDR"), "/")}
	now := time.Now()
	inside := "jaeger_inside_" + runID
	outside := "jaeger_outside_" + runID
	td := ptrace.NewTraces()
	for i, item := range []struct {
		service string
		age     time.Duration
	}{{inside, 2 * time.Hour}, {outside, 25 * time.Hour}} {
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", item.service)
		span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		var tid pcommon.TraceID
		var sid pcommon.SpanID
		tid[15], sid[7] = byte(i+1), byte(i+1)
		span.SetTraceID(tid)
		span.SetSpanID(sid)
		span.SetName("default-window")
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(-item.age)))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(now.Add(-item.age + time.Second)))
	}
	body, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if code, body := ing.raw("POST", "/otlp/v1/traces", nil, "application/json", body, nil); code != 200 {
		t.Fatalf("OTLP traces: %d %s", code, body)
	}
	services := anyList(qry.getJ("/jaeger/api/services", nil))
	found := map[string]bool{}
	for _, s := range services {
		if v, ok := s.(string); ok {
			found[v] = true
		}
	}
	if !found[inside] || found[outside] {
		t.Fatalf("default Jaeger window: wanted %q and not %q, got %v", inside, outside, services)
	}
	t.Log("default Jaeger window includes 2h and excludes 25h")
}
