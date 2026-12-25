// Fixed-corpus, single-host diagnostic. Run from the obsd Go module.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const steps = 2048

var (
	httpc = &http.Client{Timeout: 45 * time.Second}
	base  = time.Now().UTC().Truncate(time.Second).Add(-12 * time.Minute)
)

func ck(err error) {
	if err != nil {
		panic(err)
	}
}

func call(method, path, ct string, b []byte) ([]byte, error) {
	req, err := http.NewRequest(method, path, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", ct)
	if ct == "application/x-protobuf" {
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	}
	r, err := httpc.Do(req)
	if err != nil {
		return nil, err
	}
	defer r.Body.Close()
	out, err := io.ReadAll(r.Body)
	if r.StatusCode < 200 || r.StatusCode >= 300 {
		return nil, fmt.Errorf("%s: %s %.300s", path, r.Status, out)
	}
	return out, err
}

type (
	target struct{ name, p, l, j, g string }
	corpus struct {
		n, logs, spans int
		name           string
		samples, lines [4][][]byte
		traces         [4][]ptraceotlp.ExportRequest
	}
)

func data(n int) *corpus { return dataNamed(n, fmt.Sprintf("perf%d", n)) }

func dataNamed(n int, name string) *corpus {
	d := &corpus{n: n, logs: n * 100, spans: n * 50, name: name}
	for w := 0; w < 4; w++ {
		per := n / 4
		ls := make([][]prompb.Label, per)
		for i := range ls {
			ls[i] = []prompb.Label{{Name: "__name__", Value: "replay_total"}, {Name: "group", Value: fmt.Sprint(w)}, {Name: "job", Value: d.name}, {Name: "series", Value: strconv.Itoa(i + w*per)}}
		}
		for t := 0; t < steps; t++ {
			wr := prompb.WriteRequest{Timeseries: make([]prompb.TimeSeries, per)}
			for i := range ls {
				wr.Timeseries[i] = prompb.TimeSeries{Labels: ls[i], Samples: []prompb.Sample{{Timestamp: base.UnixMilli() + int64(t*250), Value: float64(i + t)}}}
			}
			raw, err := wr.Marshal()
			ck(err)
			d.samples[w] = append(d.samples[w], snappy.Encode(nil, raw))
		}
		for i := 0; i < d.logs/4; i += 200 {
			var vs [][2]string
			for k := i; k < min(i+200, d.logs/4); k++ {
				x := int64(k*4 + w)
				ts := base.UnixNano() + x*int64(500*time.Second)/int64(d.logs)
				v := "accepted"
				if x%10 == 0 {
					v = "retry"
				}
				vs = append(vs, [2]string{strconv.FormatInt(ts, 10), fmt.Sprintf("level=info order=%d state=%s", x, v)})
			}
			raw, err := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"job": d.name, "host": fmt.Sprintf("h%d", w)}, "values": vs}}})
			ck(err)
			d.lines[w] = append(d.lines[w], raw)
		}
		makeTraces(d, w)
	}
	return d
}

func makeTraces(d *corpus, w int) {
	for i := 0; i < d.spans/4; i += 100 {
		td := ptrace.NewTraces()
		r := td.ResourceSpans().AppendEmpty()
		r.Resource().Attributes().PutStr("service.name", d.name)
		s := r.ScopeSpans().AppendEmpty().Spans()
		for k := i; k < min(i+100, d.spans/4); k++ {
			x := uint64(k*4 + w + 1)
			var tid pcommon.TraceID
			binary.BigEndian.PutUint64(tid[:8], uint64(d.n))
			binary.BigEndian.PutUint64(tid[8:], x)
			var sid pcommon.SpanID
			binary.BigEndian.PutUint64(sid[:], x)
			p := s.AppendEmpty()
			p.SetTraceID(tid)
			p.SetSpanID(sid)
			p.SetName("checkout")
			start := base.Add(time.Duration(x) * 500 * time.Second / time.Duration(d.spans))
			p.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
			p.SetEndTimestamp(pcommon.NewTimestampFromTime(start.Add(time.Millisecond)))
			v := "ok"
			if x%10 == 0 {
				v = "retry"
			}
			p.Attributes().PutStr("result", v)
			e := p.Events().AppendEmpty()
			e.SetName("work")
			e.SetTimestamp(p.StartTimestamp())
			e.Attributes().PutStr("stage", v)
		}
		d.traces[w] = append(d.traces[w], ptraceotlp.NewExportRequestFromTraces(td))
	}
}

func ingest(d *corpus, t target, signal string) {
	ingestN(d, t, signal, map[string]int{"metrics": d.n * steps, "logs": d.logs, "traces": d.spans}[signal])
}

func ingestN(d *corpus, t target, signal string, total int) []time.Duration {
	return ingestPaced(d, t, signal, total, 0, "")
}

// ingestPaced sends the corpus with 4 writers. With rate > 0 (items/s over
// all writers) each writer sends on a fixed schedule, open loop: a slow
// server makes requests queue up behind it, the way production clients
// would, instead of slowing the load down. tag != "" prints PACED_* lines.
// ackLog prints one line per request when OBS_REPLAY_ACK_LOG is set, so a
// single stall can be placed on the ingester's timeline: of the small job
// only, or of every job with OBS_REPLAY_ACK_LOG=all.
var (
	ackLogOn  = os.Getenv("OBS_REPLAY_ACK_LOG") != ""
	ackLogAll = os.Getenv("OBS_REPLAY_ACK_LOG") == "all"
	// otlpHTTPTraces switches the traces branch to OTLP/HTTP (-otlp-http).
	otlpHTTPTraces bool
)

func ackLog(n int, signal string, w int, begin time.Time) {
	if ackLogOn && (n == 200 || ackLogAll) {
		fmt.Printf("ACKLOG\t%s\t%d\t%.6f\t%.3f\t%d\n", signal, w, float64(begin.UnixNano())/1e9, float64(time.Since(begin).Microseconds())/1000, n)
	}
}

func ingestPaced(d *corpus, t target, signal string, total int, rate float64, tag string) []time.Duration {
	var conn *grpc.ClientConn
	var cl ptraceotlp.GRPCClient
	var err error
	if signal == "traces" {
		conn, err = grpc.NewClient(t.g, grpc.WithTransportCredentials(insecure.NewCredentials()))
		ck(err)
		defer func() { _ = conn.Close() }()
		cl = ptraceotlp.NewGRPCClient(conn)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 4)
	var acks [4][]time.Duration
	start := time.Now()
	perReq := map[string]float64{"metrics": float64(d.n / 4), "logs": 200, "traces": 100}[signal]
	for w := 0; w < 4; w++ {
		wg.Go(func() {
			var e error
			sent := 0
			pace := func() {
				if rate > 0 {
					due := start.Add(time.Duration(float64(sent) * perReq / (rate / 4) * float64(time.Second)))
					time.Sleep(time.Until(due))
				}
				sent++
			}
			switch signal {
			case "metrics":
				for _, b := range d.samples[w] {
					pace()
					begin := time.Now()
					_, e = callWithRetry("POST", t.p+"/api/v1/write", "application/x-protobuf", b)
					acks[w] = append(acks[w], time.Since(begin))
					ackLog(d.n, "metrics", w, begin)
					if e != nil {
						break
					}
				}
			case "logs":
				for _, b := range d.lines[w] {
					pace()
					begin := time.Now()
					_, e = callWithRetry("POST", t.l+"/loki/api/v1/push", "application/json", b)
					acks[w] = append(acks[w], time.Since(begin))
					ackLog(d.n, "logs", w, begin)
					if e != nil {
						break
					}
				}
			case "traces":
				for _, b := range d.traces[w] {
					pace()
					begin := time.Now()
					if otlpHTTPTraces {
						raw, err := b.MarshalProto()
						if err != nil {
							e = err
							break
						}
						_, e = callWithRetry("POST", t.p+"/otlp/v1/traces", "application/x-protobuf", raw)
						acks[w] = append(acks[w], time.Since(begin))
						ackLog(d.n, "traces", w, begin)
						if e != nil {
							break
						}
						continue
					}
					r, err := exportTracesWithRetry(cl, b)
					acks[w] = append(acks[w], time.Since(begin))
					ackLog(d.n, "traces", w, begin)
					if err != nil {
						e = err
						break
					}
					if r.PartialSuccess().RejectedSpans() != 0 {
						e = fmt.Errorf("rejected spans: %d", r.PartialSuccess().RejectedSpans())
						break
					}
				}
			}
			if e != nil {
				failures <- e
			}
		})
	}
	wg.Wait()
	close(failures)
	for e := range failures {
		ck(e)
	}
	all := slices.Concat(acks[:]...)
	slices.Sort(all)
	p95 := float64(all[(95*len(all)+99)/100-1]) / 1e6
	p99 := float64(all[(99*len(all)+99)/100-1]) / 1e6
	if tag != "" {
		fmt.Printf("PACED_INGEST\t%s\t%s\t%.0f\t%.0f\t%.3f\n", tag, signal, rate, float64(total)/time.Since(start).Seconds(), p95)
		return all
	}
	fmt.Printf("INGEST\t%d\t%s\t%s\t%d\t%.3f\t%.0f\n", d.n, t.name, signal, total, time.Since(start).Seconds(), float64(total)/time.Since(start).Seconds())
	fmt.Printf("ACK_P95_MS\t%d\t%s\t%d\t%.3f\n", d.n, signal, len(all), p95)
	fmt.Printf("ACK_P99_MS\t%d\t%s\t%d\t%.3f\n", d.n, signal, len(all), p99)
	return all
}

func query(d *corpus, t target, key string) (float64, error) {
	end := base.Add(time.Duration(steps-1) * 250 * time.Millisecond)
	v := url.Values{}
	var path string
	switch key {
	case "grouped rate":
		path = t.p + "/api/v1/query_range"
		v.Set("query", fmt.Sprintf(`sum by (group) (rate(replay_total{job="%s"}[5m]))`, d.name))
		v.Set("start", base.Add(5*time.Minute).Format(time.RFC3339Nano))
		v.Set("end", end.Format(time.RFC3339Nano))
		v.Set("step", "15")
	case "log count":
		path = t.l + "/loki/api/v1/query"
		v.Set("query", fmt.Sprintf(`sum(count_over_time({job="%s"}[10m]))`, d.name))
		v.Set("time", strconv.FormatInt(end.UnixNano(), 10))
	default:
		path = t.j + "/api/traces"
		v.Set("service", d.name)
		v.Set("start", strconv.FormatInt(base.UnixMicro(), 10))
		v.Set("end", strconv.FormatInt(end.UnixMicro(), 10))
		v.Set("limit", "20")
		if key == "span tag" {
			v.Set("tags", `{"result":"retry"}`)
		}
		if key == "event tag" {
			v.Set("tags", `{"stage":"retry"}`)
		}
	}
	start := time.Now()
	b, e := call("GET", path+"?"+v.Encode(), "", nil)
	ms := float64(time.Since(start)) / float64(time.Millisecond)
	if e != nil {
		return 0, e
	}
	if key == "grouped rate" || key == "log count" {
		var r struct {
			Status string
			Data   struct {
				Result []struct {
					Metric map[string]string
					Value  []any
					Values [][]any
				}
			}
		}
		if e = json.Unmarshal(b, &r); e != nil {
			return 0, e
		}
		valid := r.Status == "success"
		n := 0
		if key == "grouped rate" {
			valid = valid && len(r.Data.Result) == 4
			groups := map[string]bool{}
			for _, s := range r.Data.Result {
				group, err := strconv.Atoi(s.Metric["group"])
				valid = valid && err == nil && group >= 0 && group < 4 && !groups[s.Metric["group"]] && len(s.Values) == 15
				groups[s.Metric["group"]] = true
				for _, pt := range s.Values {
					n++
					if len(pt) != 2 {
						valid = false
						continue
					}
					f, err := strconv.ParseFloat(fmt.Sprint(pt[1]), 64)
					valid = valid && err == nil && math.Abs(f-float64(d.n)) < 1e-6
				}
			}
			valid = valid && n == 4*15
		} else {
			valid = valid && len(r.Data.Result) == 1 && len(r.Data.Result[0].Value) == 2 && fmt.Sprint(r.Data.Result[0].Value[1]) == fmt.Sprint(d.logs)
		}
		if !valid {
			return 0, fmt.Errorf("wrong result: %.300s", b)
		}
	} else {
		var r struct {
			Data []struct {
				TraceID string
				Spans   []struct{ TraceID string }
			}
		}
		if e = json.Unmarshal(b, &r); e != nil {
			return 0, e
		}
		want := 20
		if len(r.Data) != want {
			return 0, fmt.Errorf("expected %d traces, got %d (%.160s)", want, len(r.Data), b)
		}
		seen := map[string]bool{}
		for _, tr := range r.Data {
			if len(tr.TraceID) != 32 || tr.TraceID[:16] != fmt.Sprintf("%016x", d.n) || len(tr.Spans) != 1 || tr.TraceID != tr.Spans[0].TraceID || seen[tr.TraceID] {
				return 0, fmt.Errorf("invalid trace %s", tr.TraceID)
			}
			seen[tr.TraceID] = true
			i, e := strconv.ParseUint(tr.TraceID[len(tr.TraceID)-16:], 16, 64)
			if e != nil || i == 0 || i > uint64(d.spans) || key != "service" && i%10 != 0 {
				return 0, fmt.Errorf("unexpected trace %s", tr.TraceID)
			}
		}
	}
	return ms, nil
}

func phase(label string) { fmt.Printf("PHASE\t%.6f\t%s\n", float64(time.Now().UnixMicro())/1e6, label) }

// Visibility of an acknowledged log on the normal read path, without forcing a flush.
func visibility(write, read target) {
	ts := time.Now()
	payload := fmt.Sprintf(`{"streams":[{"stream":{"job":"visibility"},"values":[["%d","marker"]]}]}`, ts.UnixNano())
	_, err := call("POST", write.l+"/loki/api/v1/push", "application/json", []byte(payload))
	ck(err)
	start := time.Now()
	v := url.Values{"query": {`{job="visibility"}`}, "start": {strconv.FormatInt(ts.Add(-time.Second).UnixNano(), 10)}, "end": {strconv.FormatInt(ts.Add(time.Second).UnixNano(), 10)}}
	for time.Since(start) < 30*time.Second {
		b, err := call("GET", read.l+"/loki/api/v1/query_range?"+v.Encode(), "", nil)
		ck(err)
		var r struct {
			Data struct{ Result []struct{ Values [][]string } }
		}
		ck(json.Unmarshal(b, &r))
		for _, stream := range r.Data.Result {
			for _, val := range stream.Values {
				if len(val) == 2 && val[1] == "marker" {
					fmt.Printf("VISIBLE_MS\t%.2f\n", float64(time.Since(start))/1e6)
					return
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	panic("log marker not visible within 30s")
}

func main() {
	mode := flag.String("mode", "standalone", "standalone, split, or reference")
	w := flag.String("write", "", "remote write and (on obsd) Loki push base URL")
	q := flag.String("read", "", "PromQL read base URL")
	l := flag.String("loki", "", "reference Loki base URL")
	j := flag.String("jaeger", "", "reference Jaeger base URL")
	g := flag.String("grpc", "", "OTLP gRPC ingest host:port")
	quiet := flag.Bool("quiet", false, "measure 100 sequential single-sample write ACKs only")
	readers := flag.Int("async-readers", 0, "run the fixed-rate OTLP + concurrent LogQL + /ready diagnostic on an empty standalone store")
	logSize := flag.Int("async-log-size", 0, "with -async-readers: write 20 lines per push (100 or 4096 bytes) instead of 100 spans per export")
	shape := flag.String("write-shape", "", "on an empty standalone store: spans-repeat, spans-unique, logs-100, logs-4096, or logs-4096-burst (overload probe)")
	otlpHTTP := flag.Bool("otlp-http", false, "send spans as OTLP/HTTP to the write URL instead of OTLP/gRPC")
	paired := flag.String("paired", "", "JSON list of standalone {name,http,grpc,cgroup} endpoints for the rotating large-corpus trial")
	steady := flag.String("steady", "", "cgroup of an empty standalone store: fixed-rate ingest with a continuous dashboard")
	factor := flag.Float64("steady-factor", 1, "with -steady: multiple of the fixed ingest rate, 0 for reads only")
	writeOnly := flag.Bool("steady-write-only", false, "with -steady: no dashboard")
	unix := flag.Int64("base", base.Unix(), "corpus start (unix seconds)")
	flag.Parse()
	otlpHTTPTraces = *otlpHTTP
	if *quiet {
		// Same series, strictly increasing timestamps; no other in-flight request.
		var latencies []time.Duration
		for i := 0; i < 105; i++ {
			ts := time.Now()
			req := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{Labels: []prompb.Label{{Name: "__name__", Value: "quiet_ack_total"}}, Samples: []prompb.Sample{{Timestamp: ts.UnixMilli(), Value: float64(i)}}}}}
			raw, err := req.Marshal()
			ck(err)
			payload := snappy.Encode(nil, raw)
			start := time.Now()
			_, err = call("POST", *w+"/api/v1/write", "application/x-protobuf", payload)
			ck(err)
			if i >= 5 {
				latencies = append(latencies, time.Since(start))
			}
			time.Sleep(25 * time.Millisecond)
		}
		slices.Sort(latencies)
		fmt.Printf("QUIET_ACK_MS\t%d\t%.3f\t%.3f\n", len(latencies), float64(latencies[49])/1e6, float64(latencies[94])/1e6)
		return
	}
	base = time.Unix(*unix, 0).UTC()
	if *shape != "" {
		writeShape(target{name: "standalone", p: *w, l: *w, g: *g}, *shape)
		return
	}
	if *readers != 0 {
		if *readers < 1 || *readers > 64 {
			panic("-async-readers must be between 1 and 64")
		}
		if *logSize != 0 && *logSize != 100 && *logSize != 4096 {
			panic("-async-log-size must be 0, 100, or 4096")
		}
		asyncBoundary(target{name: "standalone", p: *w, l: *w, g: *g}, *readers, *logSize)
		return
	}
	if *steady != "" {
		steadyReplay(target{name: "standalone", p: *w, l: *w, j: *w, g: *g}, *steady, steadyLoad{*factor, !*writeOnly})
		return
	}
	if *paired != "" {
		pairedReplay(*paired)
		return
	}
	wr, rd := target{*mode, *w, *w, *w, *g}, target{*mode, *q, *q, *q, ""}
	if *mode == "reference" {
		wr.l = *l
		rd.l = *l
		rd.j = *j
	}
	small, large := data(200), data(2000)
	phase("idle")
	time.Sleep(2 * time.Second)
	phase("visibility")
	visibility(wr, rd)
	keys := []string{"grouped rate", "log count", "service", "span tag", "event tag"}
	for _, d := range []*corpus{small, large} {
		phase(fmt.Sprintf("write-%d", d.n))
		done := make(chan struct{})
		var reader sync.WaitGroup
		if d == large {
			reader.Go(func() {
				// An independent dashboard reads the already-committed small job.
				tick := time.NewTicker(200 * time.Millisecond)
				defer tick.Stop()
				for i := 0; ; i++ {
					select {
					case <-done:
						return
					case <-tick.C:
						key := keys[i%len(keys)]
						ms, err := query(small, rd, key)
						ck(err)
						fmt.Printf("MIXED\t%s\t%.3f\n", key, ms)
					}
				}
			})
		}
		for _, sig := range []string{"metrics", "logs", "traces"} {
			ingest(d, wr, sig)
		}
		close(done)
		reader.Wait()
		if *mode != "reference" {
			start := time.Now()
			_, err := call("POST", wr.p+"/api/v1/admin/flush", "", nil)
			ck(err)
			fmt.Printf("FLUSH_MS\t%d\t%.2f\n", d.n, float64(time.Since(start))/1e6)
			series := 200
			if d == large {
				series += 2000
			}
			checkLake(rd.p, series*steps, series*100+1, series*50)
		}
		phase(fmt.Sprintf("query-%d", d.n))
		for i := 0; i < 20; i++ {
			for _, key := range keys {
				ms, err := query(d, rd, key)
				ck(err)
				fmt.Printf("QUERY\t%d\t%s\t%.3f\n", d.n, key, ms)
			}
		}
	}
	pacedPhase(wr, rd, small)
	phase("done")
}

// Paced load, identical for every stack: metrics and logs at once at a
// fixed rate (about 20 s of a 1,000-series corpus, well under every
// stack's capacity) while the dashboard reads the committed small job.
// Unlike the mixed phase, faster ingest does not mean more load here.
// Traces are not paced: the reference Jaeger keeps every span in memory
// and already peaks near its 512 MiB limit; the dashboard still queries
// traces.
var pacedRates = map[string]float64{"metrics": 100_000, "logs": 5_000}

func pacedPhase(wr, rd target, small *corpus) {
	d := dataNamed(1000, "paced")
	keys := []string{"grouped rate", "log count", "service", "span tag", "event tag"}
	phase("paced")
	done := make(chan struct{})
	var reader sync.WaitGroup
	reader.Go(func() {
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			case <-tick.C:
				key := keys[i%len(keys)]
				ms, err := query(small, rd, key)
				ck(err)
				fmt.Printf("PACED\t%s\t%.3f\n", key, ms)
			}
		}
	})
	var writers sync.WaitGroup
	for _, sig := range []string{"metrics", "logs"} {
		total := map[string]int{"metrics": d.n * steps, "logs": d.logs}[sig]
		writers.Go(func() { ingestPaced(d, wr, sig, total, pacedRates[sig], "1000") })
	}
	writers.Wait()
	close(done)
	reader.Wait()
}

func checkLake(base string, samples, logs, spans int) {
	b, err := call("GET", base+"/api/v1/status/lake", "", nil)
	ck(err)
	var lake struct {
		Tables []struct {
			Table string
			Rows  int
		}
	}
	ck(json.Unmarshal(b, &lake))
	want := map[string]int{"metrics_samples": samples, "logs": logs, "spans": spans}
	for _, t := range lake.Tables {
		if rows, ok := want[t.Table]; ok && rows == t.Rows {
			delete(want, t.Table)
		}
	}
	if len(want) != 0 {
		panic(fmt.Sprintf("incorrect committed counts: %s", b))
	}
}
