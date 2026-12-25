// Command obsbench runs head-to-head ingest and query benchmarks of obsd
// against real Prometheus, Loki and Jaeger (see the compose "bench" profile
// and `task bench-stack`). It prints a markdown report and saves it under bench/.
//
// The reference systems run as single-node, default-config containers on the
// same machine: results are directional for this hardware, not absolute
// production numbers.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type counts struct {
	items, bytes, errs, reqs int64
	elapsed                  time.Duration
	mu                       sync.Mutex
	lat                      []float64
}

func (c *counts) done(latMS float64, items, byts int64) {
	atomic.AddInt64(&c.items, items)
	atomic.AddInt64(&c.reqs, 1)
	atomic.AddInt64(&c.bytes, byts)
	c.mu.Lock()
	c.lat = append(c.lat, latMS)
	c.mu.Unlock()
}

func (c *counts) err() {
	atomic.AddInt64(&c.errs, 1)
	atomic.AddInt64(&c.reqs, 1)
}

func pct(lats []float64, p float64) float64 {
	if len(lats) == 0 {
		return 0
	}
	s := append([]float64(nil), lats...)
	sort.Float64s(s)
	i := int(float64(len(s)-1) * p)
	return s[i]
}

type target struct {
	name string
	url  string
}

func main() {
	var (
		obsd       = flag.String("obsd", "http://localhost:19096", "obsd HTTP base URL (empty to skip)")
		obsdGRPC   = flag.String("obsd-grpc", "localhost:14331", "obsd OTLP gRPC address")
		prom       = flag.String("prom", "http://localhost:19095", "reference Prometheus base URL (empty to skip)")
		loki       = flag.String("loki", "http://localhost:13100", "reference Loki base URL (empty to skip)")
		jaeger     = flag.String("jaeger", "http://localhost:18686", "reference Jaeger query base URL (empty to skip)")
		jaegerOTLP = flag.String("jaeger-otlp", "localhost:14330", "reference Jaeger OTLP gRPC address")

		duration = flag.Duration("duration", 60*time.Second, "ingest duration per signal")
		writers  = flag.Int("writers", 4, "concurrent writers per target")
		series   = flag.Int("series", 2000, "active series cardinality")
		batch    = flag.Int("batch", 500, "series per remote-write request (2 samples each)")
		logBatch = flag.Int("log-batch", 200, "log lines per push request")
		trBatch  = flag.Int("trace-batch", 100, "spans per OTLP export (10 traces x 10 spans)")
		iters    = flag.Int("iterations", 10, "query iterations for latency percentiles")
		stats    = flag.Bool("stats", true, "sample docker container CPU/mem during ingest")
		out      = flag.String("out", "", "also write the report to this file")
	)
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	report := new(strings.Builder)
	fmt.Fprintf(report, "# obsbench — %s\n\n", time.Now().Format(time.RFC3339))
	fmt.Fprintf(report, "params: duration=%s writers=%d series=%d batch=%d logBatch=%d traceBatch=%d\n\n",
		*duration, *writers, *series, *batch, *logBatch, *trBatch)

	var statSampler *dockerStats
	if *stats {
		statSampler = startStats("obs-bench")
		defer statSampler.stop()
	}

	metrics := []target{}
	if *obsd != "" {
		waitReady(ctx, "obsd", *obsd+"/ready")
		metrics = append(metrics, target{"obsd", *obsd})
	}
	if *prom != "" {
		waitReady(ctx, "prometheus", *prom+"/-/ready")
		metrics = append(metrics, target{"prometheus", *prom})
	}
	logT := []target{}
	if *obsd != "" {
		logT = append(logT, target{"obsd", *obsd})
	}
	if *loki != "" {
		waitReady(ctx, "loki", *loki+"/ready")
		logT = append(logT, target{"loki", *loki})
	}
	if *jaeger != "" {
		waitReady(ctx, "jaeger", *jaeger+"/")
	}

	// ---- metrics ---------------------------------------------------------
	fmt.Fprintf(report, "## Metrics (Prometheus remote write)\n\n")
	var winBegin int64
	for _, t := range metrics {
		if t.name == "obsd" {
			winBegin = time.Now().Unix()
		}
		c := benchRemoteWrite(t.url, *writers, *duration, *series, *batch)
		fmt.Fprintf(report, "ingest %s: **%.0f samples/s**, %.1f req/s, lat p50 %.1fms p95 %.1fms p99 %.1fms, errors %d, payload %.1f MB/s\n",
			t.name, float64(c.items)/c.elapsed.Seconds(), float64(c.reqs)/c.elapsed.Seconds(),
			pct(c.lat, .5), pct(c.lat, .95), pct(c.lat, .99), c.errs, float64(c.bytes)/c.elapsed.Seconds()/1e6)
	}
	if *obsd != "" {
		flushObsd(report, *obsd) // measure the lake, not only the hot buffer
		time.Sleep(2 * time.Second)
	}
	winEnd := time.Now().Unix()
	qs := []qcase{
		{"instant rate", "/api/v1/query", url.Values{"query": {`sum(rate(bench_requests_total[5m]))`}, "time": {strconv.FormatInt(winEnd-2, 10)}}, false},
		{"grouped range 15s", "/api/v1/query_range", url.Values{
			"query": {`sum by (instance) (rate(bench_requests_total[5m]))`}, "step": {"15s"},
			"start": {strconv.FormatInt(winBegin, 10)}, "end": {strconv.FormatInt(winEnd, 10)},
		}, false},
		{"topk range", "/api/v1/query_range", url.Values{
			"query": {`topk(10, sum by (series) (rate(bench_requests_total[5m])))`}, "step": {"60s"},
			"start": {strconv.FormatInt(winBegin, 10)}, "end": {strconv.FormatInt(winEnd, 10)},
		}, false},
		{"series lookup", "/api/v1/series", url.Values{"match[]": {`{job="obsbench"}`}}, false},
	}
	runQuerySuite(report, "metrics", metrics, qs, *iters)

	// ---- logs ------------------------------------------------------------
	fmt.Fprintf(report, "\n## Logs (Loki push)\n\n")
	for _, t := range logT {
		c := benchLokiPush(t.url, *writers, *duration, *logBatch)
		fmt.Fprintf(report, "ingest %s: **%.0f lines/s**, %.1f req/s, lat p50 %.1fms p95 %.1fms p99 %.1fms, errors %d, payload %.1f MB/s\n",
			t.name, float64(c.items)/c.elapsed.Seconds(), float64(c.reqs)/c.elapsed.Seconds(),
			pct(c.lat, .5), pct(c.lat, .95), pct(c.lat, .99), c.errs, float64(c.bytes)/c.elapsed.Seconds()/1e6)
	}
	nowNS := time.Now().UnixNano()
	lq := []qcase{
		{"line filter 1h", "/loki/api/v1/query_range", url.Values{
			"query": {`{job="obsbench"} |= "error"`}, "limit": {"100"},
			"start": {strconv.FormatInt(nowNS-int64(*duration)*2, 10)}, "end": {strconv.FormatInt(nowNS, 10)},
		}, false},
		{"count_over_time", "/loki/api/v1/query", url.Values{
			"query": {`sum(count_over_time({job="obsbench"}[5m]))`},
			"time":  {strconv.FormatInt(time.Now().Unix(), 10)},
		}, false},
		{"label values", "/loki/api/v1/label/host/values", url.Values{
			"start": {strconv.FormatInt(nowNS-int64(*duration)*2, 10)}, "end": {strconv.FormatInt(nowNS, 10)},
		}, false},
	}
	if *obsd != "" {
		flushObsd(report, *obsd)
	}
	runQuerySuite(report, "logs", logT, lq, *iters)

	// ---- traces ----------------------------------------------------------
	fmt.Fprintf(report, "\n## Traces (OTLP gRPC)\n\n")
	type gtarget struct {
		name string
		addr string
		base string
	}
	gt := []gtarget{}
	if *obsd != "" {
		gt = append(gt, gtarget{"obsd", *obsdGRPC, *obsd})
	}
	if *jaeger != "" {
		gt = append(gt, gtarget{"jaeger", *jaegerOTLP, *jaeger})
	}
	for _, t := range gt {
		c := benchOTLPTraces(t.addr, *writers, *duration, *trBatch)
		fmt.Fprintf(report, "ingest %s: **%.0f spans/s**, %.1f req/s, lat p50 %.1fms p95 %.1fms p99 %.1fms, errors %d\n",
			t.name, float64(c.items)/c.elapsed.Seconds(), float64(c.reqs)/c.elapsed.Seconds(),
			pct(c.lat, .5), pct(c.lat, .95), pct(c.lat, .99), c.errs)
	}
	if *obsd != "" {
		flushObsd(report, *obsd)
		time.Sleep(2 * time.Second)
	}
	traceQuery := []target{}
	for _, t := range gt {
		traceQuery = append(traceQuery, target{t.name, t.base})
	}
	tq := []qcase{
		{"services", "/api/services", nil, true},
		{"search by service", "/api/traces", url.Values{
			"service": {"obsbench"}, "limit": {"20"},
			"start": {strconv.FormatInt((winBegin-60)*1e6, 10)},
			"end":   {strconv.FormatInt((winEnd+60)*1e6, 10)},
		}, true},
	}
	runQuerySuite(report, "traces", traceQuery, tq, *iters)

	if statSampler != nil {
		fmt.Fprintf(report, "\n## Container resources (avg / max while sampling)\n\n")
		fmt.Fprint(report, statSampler.table())
	}

	fmt.Fprintln(report, "\n_Note: reference systems run as single-node default-config containers; obsd flushes to the RustFS lake mid-run. Directional results for this machine only._")

	path := *out
	if path == "" {
		path = filepath.Join("bench", "results-"+time.Now().Format("20060102-150405")+".md")
	}
	fmt.Print(report.String())
	err := os.MkdirAll(filepath.Dir(path), 0o755)
	if err == nil {
		err = os.WriteFile(path, []byte(report.String()), 0o644)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "report not saved:", err)
		os.Exit(1)
	}
	fmt.Printf("\nreport saved to %s\n", path)
}

// ---- helpers --------------------------------------------------------------

func waitReady(ctx context.Context, name, url string) {
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode < 500 {
				return
			}
		}
		select {
		case <-ctx.Done():
			fmt.Fprintf(os.Stderr, "%s never became ready\n", name)
			os.Exit(1)
		case <-time.After(2 * time.Second):
		}
	}
	fmt.Fprintf(os.Stderr, "%s never became ready (timeout)\n", name)
	os.Exit(1)
}

var (
	httpClient  = &http.Client{Timeout: 60 * time.Second}
	queryClient = &http.Client{Timeout: 3 * time.Minute} // slow but successful queries are data, not failures
	flushClient = &http.Client{Timeout: 5 * time.Minute} // lake flushes can legitimately take minutes
)

// flushObsd forces obsd's hot buffer into the lake and reports how long that took.
func flushObsd(report *strings.Builder, base string) {
	t0 := time.Now()
	resp, err := flushClient.Post(base+"/api/v1/admin/flush", "", nil)
	if err != nil {
		fmt.Fprintf(report, "obsd flush FAILED after %s: %v\n", time.Since(t0).Round(time.Millisecond), err)
		return
	}
	resp.Body.Close()
	if resp.StatusCode != 204 {
		fmt.Fprintf(report, "obsd flush: http %d\n", resp.StatusCode)
		return
	}
	fmt.Fprintf(report, "obsd flush to lake: %s\n", time.Since(t0).Round(time.Millisecond))
}

// ---- metrics ingest --------------------------------------------------------

func max(v []float64) float64 {
	m := 0.0
	for _, x := range v {
		if x > m {
			m = x
		}
	}
	return m
}

// ---- docker stats ----------------------------------------------------------
