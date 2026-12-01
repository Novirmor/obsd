package main

// Data generation: traces, logs and metrics bodies for each protocol.

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

type gen struct {
	rng      *rand.Rand
	counters map[string]float64
	hist     map[string][]uint64
	histSum  map[string]float64
	start    time.Time

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
	stats map[string]*tstat
}

type tstat struct{ ok, err int64 }

func (g *gen) record(name string, failed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.stats[name]
	if s == nil {
		s = &tstat{}
		g.stats[name] = s
	}
	if failed {
		s.err++
	} else {
		s.ok++
	}
}

// status renders the per-target counters as "go=12/1 og=13/0" (ok/err).
func (g *gen) status() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	names := make([]string, 0, len(g.stats))
	for n := range g.stats {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, n := range names {
		s := g.stats[n]
		fmt.Fprintf(&b, "%s=%d/%d ", n, s.ok, s.err)
	}
	return b.String()
}

// conn lazily dials (and caches) an insecure gRPC connection per address.
func (g *gen) conn(addr string) *grpc.ClientConn {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c, ok := g.conns[addr]; ok {
		return c
	}
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("grpc dial %s: %v", addr, err)
	}
	g.conns[addr] = c
	return c
}

func (g *gen) ctx() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if *tenantID != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "X-Scope-OrgID", *tenantID)
	}
	return ctx, cancel
}

func randID(r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	r.Read(b)
	return b
}

type spanInfo struct {
	trace pcommon.TraceID
	span  pcommon.SpanID
	svc   string
	name  string
	err   bool
	start time.Time
	dur   time.Duration
}

// traces builds frontend → checkout → (payment, inventory) call trees.
func (g *gen) traces(now time.Time) (ptrace.Traces, []spanInfo) {
	td := ptrace.NewTraces()
	bySvc := map[string]ptrace.SpanSlice{}
	for _, svc := range services {
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", svc)
		rs.Resource().Attributes().PutStr("service.namespace", "shop")
		rs.Resource().Attributes().PutStr("deployment.environment", "demo")
		rs.Resource().Attributes().PutStr("host.name", svc+"-1")
		ss := rs.ScopeSpans().AppendEmpty()
		ss.Scope().SetName("obsgen")
		bySvc[svc] = ss.Spans()
	}
	var infos []spanInfo
	for i := 0; i < *traceN; i++ {
		var tid pcommon.TraceID
		copy(tid[:], randID(g.rng, 16))
		start := now.Add(-time.Duration(g.rng.Intn(4000)) * time.Millisecond)
		route := routes[g.rng.Intn(len(routes))]
		fail := g.rng.Float64() < 0.1
		var add func(svc, name string, parent pcommon.SpanID, st time.Time, depth int, kind ptrace.SpanKind) (pcommon.SpanID, time.Duration)
		add = func(svc, name string, parent pcommon.SpanID, st time.Time, depth int, kind ptrace.SpanKind) (pcommon.SpanID, time.Duration) {
			var sid pcommon.SpanID
			copy(sid[:], randID(g.rng, 8))
			dur := time.Duration(5+g.rng.Intn(80)) * time.Millisecond
			if depth == 1 {
				for _, child := range []string{"payment", "inventory"} {
					_, cd := add(child, "POST /"+child, sid, st.Add(2*time.Millisecond), depth+1, ptrace.SpanKindServer)
					dur += cd
				}
			}
			if depth == 0 {
				_, cd := add("checkout", "POST "+route, sid, st.Add(time.Millisecond), 1, ptrace.SpanKindServer)
				dur += cd
			}
			sp := bySvc[svc].AppendEmpty()
			sp.SetTraceID(tid)
			sp.SetSpanID(sid)
			sp.SetParentSpanID(parent)
			sp.SetName(name)
			sp.SetKind(kind)
			sp.SetStartTimestamp(pcommon.NewTimestampFromTime(st))
			sp.SetEndTimestamp(pcommon.NewTimestampFromTime(st.Add(dur)))
			code := 200
			isErr := fail && svc == "payment"
			if isErr {
				code = 500
				sp.Status().SetCode(ptrace.StatusCodeError)
				sp.Status().SetMessage("card declined")
				ev := sp.Events().AppendEmpty()
				ev.SetName("exception")
				ev.SetTimestamp(pcommon.NewTimestampFromTime(st.Add(dur / 2)))
				ev.Attributes().PutStr("exception.message", "card declined")
			}
			sp.Attributes().PutStr("http.route", route)
			sp.Attributes().PutInt("http.response.status_code", int64(code))
			infos = append(infos, spanInfo{tid, sid, svc, name, isErr, st, dur})
			return sid, dur
		}
		add("frontend", "GET "+route, pcommon.SpanID{}, start, 0, ptrace.SpanKindServer)
	}
	return td, infos
}

func (g *gen) logs(spans []spanInfo) plog.Logs {
	ld := plog.NewLogs()
	bySvc := map[string]plog.LogRecordSlice{}
	for _, svc := range services {
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", svc)
		rl.Resource().Attributes().PutStr("service.namespace", "shop")
		rl.Resource().Attributes().PutStr("deployment.environment", "demo")
		bySvc[svc] = rl.ScopeLogs().AppendEmpty().LogRecords()
	}
	for _, s := range spans {
		lr := bySvc[s.svc].AppendEmpty()
		lr.SetTimestamp(pcommon.NewTimestampFromTime(s.start.Add(s.dur)))
		lr.SetObservedTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		lr.SetTraceID(s.trace)
		lr.SetSpanID(s.span)
		if s.err {
			lr.SetSeverityText("ERROR")
			lr.SetSeverityNumber(plog.SeverityNumberError)
			lr.Body().SetStr(fmt.Sprintf(`{"level":"error","msg":"request failed","route":"%s","duration_ms":%d,"error":"card declined"}`, s.name, s.dur.Milliseconds()))
		} else {
			lr.SetSeverityText("INFO")
			lr.SetSeverityNumber(plog.SeverityNumberInfo)
			lr.Body().SetStr(fmt.Sprintf(`{"level":"info","msg":"request served","route":"%s","duration_ms":%d}`, s.name, s.dur.Milliseconds()))
		}
		lr.Attributes().PutStr("handler", s.name)
	}
	return ld
}

func (g *gen) metrics(now time.Time, spans []spanInfo) pmetric.Metrics {
	md := pmetric.NewMetrics()
	bounds := []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}
	for _, s := range spans {
		key := s.svc + "|" + strconv.FormatBool(s.err)
		g.counters[key]++
		if g.hist[s.svc] == nil {
			g.hist[s.svc] = make([]uint64, len(bounds)+1)
		}
		sec := s.dur.Seconds()
		i := 0
		for i < len(bounds) && sec > bounds[i] {
			i++
		}
		g.hist[s.svc][i]++
		g.histSum[s.svc] += sec
	}
	ts := pcommon.NewTimestampFromTime(now)
	st := pcommon.NewTimestampFromTime(g.start)
	for _, svc := range services {
		rm := md.ResourceMetrics().AppendEmpty()
		rm.Resource().Attributes().PutStr("service.name", svc)
		rm.Resource().Attributes().PutStr("service.namespace", "shop")
		rm.Resource().Attributes().PutStr("service.instance.id", svc+"-1")
		rm.Resource().Attributes().PutStr("deployment.environment", "demo")
		sm := rm.ScopeMetrics().AppendEmpty()
		c := sm.Metrics().AppendEmpty()
		c.SetName("http.server.requests")
		c.SetUnit("1")
		c.SetDescription("Handled requests")
		sum := c.SetEmptySum()
		sum.SetIsMonotonic(true)
		sum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
		for _, e := range []bool{false, true} {
			dp := sum.DataPoints().AppendEmpty()
			dp.SetStartTimestamp(st)
			dp.SetTimestamp(ts)
			dp.SetDoubleValue(g.counters[svc+"|"+strconv.FormatBool(e)])
			dp.Attributes().PutBool("error", e)
		}
		h := sm.Metrics().AppendEmpty()
		h.SetName("http.server.request.duration")
		h.SetUnit("s")
		h.SetDescription("Request latency")
		hist := h.SetEmptyHistogram()
		hist.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
		hdp := hist.DataPoints().AppendEmpty()
		hdp.SetStartTimestamp(st)
		hdp.SetTimestamp(ts)
		hdp.ExplicitBounds().FromRaw(bounds)
		counts := g.hist[svc]
		if counts == nil {
			counts = make([]uint64, len(bounds)+1)
		}
		hdp.BucketCounts().FromRaw(counts)
		var total uint64
		for _, x := range counts {
			total += x
		}
		hdp.SetCount(total)
		hdp.SetSum(g.histSum[svc])
		gauge := sm.Metrics().AppendEmpty()
		gauge.SetName("process.memory.usage")
		gauge.SetUnit("By")
		gdp := gauge.SetEmptyGauge().DataPoints().AppendEmpty()
		gdp.SetTimestamp(ts)
		gdp.SetIntValue(int64(100e6 + 20e6*math.Sin(float64(now.Unix())/60) + g.rng.Float64()*1e6))
	}
	return md
}

// remoteWriteBody encodes node-exporter-like series (snappy block format).
func (g *gen) remoteWriteBody(now time.Time) ([]byte, error) {
	var req prompb.WriteRequest
	ms := now.UnixMilli()
	for _, inst := range []string{"node-1:9100", "node-2:9100"} {
		for _, mode := range []string{"user", "system", "idle"} {
			k := inst + mode
			inc := map[string]float64{"user": 0.3, "system": 0.1, "idle": 0.6}[mode]
			g.counters[k] += inc * interval.Seconds() * (0.8 + 0.4*g.rng.Float64())
			req.Timeseries = append(req.Timeseries, prompb.TimeSeries{
				Labels:  []prompb.Label{{Name: "__name__", Value: "node_cpu_seconds_total"}, {Name: "cpu", Value: "0"}, {Name: "instance", Value: inst}, {Name: "job", Value: "node"}, {Name: "mode", Value: mode}},
				Samples: []prompb.Sample{{Value: g.counters[k], Timestamp: ms}},
			})
		}
		req.Timeseries = append(req.Timeseries, prompb.TimeSeries{
			Labels:  []prompb.Label{{Name: "__name__", Value: "node_memory_MemAvailable_bytes"}, {Name: "instance", Value: inst}, {Name: "job", Value: "node"}},
			Samples: []prompb.Sample{{Value: 4e9 + 1e9*math.Sin(float64(now.Unix())/120) + g.rng.Float64()*1e7, Timestamp: ms}},
		}, prompb.TimeSeries{
			Labels:  []prompb.Label{{Name: "__name__", Value: "up"}, {Name: "instance", Value: inst}, {Name: "job", Value: "node"}},
			Samples: []prompb.Sample{{Value: 1, Timestamp: ms}},
		})
	}
	req.Metadata = []prompb.MetricMetadata{
		{MetricFamilyName: "node_cpu_seconds_total", Type: prompb.MetricMetadata_COUNTER, Help: "Seconds the CPUs spent in each mode."},
		{MetricFamilyName: "node_memory_MemAvailable_bytes", Type: prompb.MetricMetadata_GAUGE, Help: "Memory available."},
	}
	raw, err := req.Marshal()
	if err != nil {
		return nil, err
	}
	return snappy.Encode(nil, raw), nil
}

// lokiPushBody encodes logfmt "syncer" lines (JSON Loki push).
func (g *gen) lokiPushBody(now time.Time) ([]byte, error) {
	type stream struct {
		Stream map[string]string `json:"stream"`
		Values [][]any           `json:"values"`
	}
	var vals [][]any
	for i := 0; i < 5; i++ {
		lvl := []string{"info", "info", "info", "warn", "error"}[g.rng.Intn(5)]
		ts := now.Add(-time.Duration(i) * 100 * time.Millisecond).UnixNano()
		line := fmt.Sprintf(`level=%s msg="sync batch" items=%d took=%dms`, lvl, g.rng.Intn(500), g.rng.Intn(900))
		vals = append(vals, []any{strconv.FormatInt(ts, 10), line})
	}
	return json.Marshal(map[string]any{"streams": []stream{{Stream: map[string]string{"job": "syncer", "env": "demo", "host": "node-1"}, Values: vals}}})
}
