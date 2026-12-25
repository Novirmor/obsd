package main

// Ingest benchmarks: remote write, Loki push and OTLP traces against obsd and the reference systems.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func benchRemoteWrite(base string, writers int, duration time.Duration, seriesN, batch int) *counts {
	c := &counts{}
	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			inst := fmt.Sprintf("i%d", w%8)
			// Each writer owns a disjoint slice of the series space: two
			// writers hitting one series would produce duplicate and
			// out-of-order samples, which Prometheus rejects.
			per := seriesN / writers
			if per < 1 {
				per = 1
			}
			lo, hi := w*per, (w+1)*per
			if w == writers-1 {
				hi = seriesN
			}
			span := hi - lo
			var n int
			var lastTS int64
			for time.Now().Before(deadline) {
				var wr prompb.WriteRequest
				// One sample per series per request, timestamps strictly
				// increasing per writer: repeated (now-15s, now) pairs would
				// be out of order for the same series.
				ts := time.Now().UnixMilli()
				if ts <= lastTS {
					ts = lastTS + 1
				}
				lastTS = ts
				for i := 0; i < batch; i++ {
					si := lo + (n*batch+i)%span
					wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
						Labels: []prompb.Label{
							{Name: "__name__", Value: "bench_requests_total"},
							{Name: "job", Value: "obsbench"},
							{Name: "instance", Value: inst},
							{Name: "series", Value: fmt.Sprintf("s%d", si)},
						},
						Samples: []prompb.Sample{
							{Timestamp: ts, Value: float64(ts) / 1000}, // value grows with time -> rate ~= 1/s
						},
					})
				}
				n++
				n++
				raw, err := wr.Marshal()
				if err != nil {
					c.err()
					continue
				}
				body := snappy.Encode(nil, raw)
				t0 := time.Now()
				req, _ := http.NewRequest("POST", base+"/api/v1/write", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/x-protobuf")
				req.Header.Set("Content-Encoding", "snappy")
				resp, err := httpClient.Do(req)
				lat := time.Since(t0).Seconds() * 1000
				if err != nil || resp.StatusCode != 204 {
					c.err()
					if resp != nil {
						resp.Body.Close()
					}
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				c.done(lat, int64(batch), int64(len(body)))
			}
		}(w)
	}
	wg.Wait()
	c.elapsed = duration
	return c
}

// ---- logs ingest -----------------------------------------------------------

func benchLokiPush(base string, writers int, duration time.Duration, batch int) *counts {
	c := &counts{}
	deadline := time.Now().Add(duration)
	// Globally increasing nanosecond timestamps anchored slightly in the past:
	// Loki rejects out-of-order entries within a stream.
	epoch := time.Now().Add(-2 * time.Second).UnixNano()
	var tsSeq atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			host := fmt.Sprintf("h%d", w%8)
			labels := map[string]string{"job": "obsbench", "host": host}
			for time.Now().Before(deadline) {
				values := make([][2]string, 0, batch)
				for i := 0; i < batch; i++ {
					ts := epoch + tsSeq.Add(1)
					lvl, msg := "info", "order handled"
					if i%10 == 0 {
						lvl, msg = "error", "payment failed"
					}
					values = append(values, [2]string{
						strconv.FormatInt(ts, 10),
						fmt.Sprintf("level=%s msg=%q order=%d host=%s", lvl, msg, i, host),
					})
				}
				body, err := json.Marshal(map[string]any{
					"streams": []any{map[string]any{"stream": labels, "values": values}},
				})
				if err != nil {
					c.err()
					continue
				}
				t0 := time.Now()
				req, _ := http.NewRequest("POST", base+"/loki/api/v1/push", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				resp, err := httpClient.Do(req)
				lat := time.Since(t0).Seconds() * 1000
				if err != nil || resp.StatusCode != 204 {
					c.err()
					if resp != nil {
						resp.Body.Close()
					}
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				c.done(lat, int64(batch), int64(len(body)))
			}
		}(w)
	}
	wg.Wait()
	c.elapsed = duration
	return c
}

// ---- traces ingest ---------------------------------------------------------

func benchOTLPTraces(addr string, writers int, duration time.Duration, spansPerReq int) *counts {
	c := &counts{}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "grpc %s: %v\n", addr, err)
		return c
	}
	defer func() { _ = conn.Close() }()
	cl := ptraceotlp.NewGRPCClient(conn)
	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w) + time.Now().UnixNano()))
			for time.Now().Before(deadline) {
				td := ptrace.NewTraces()
				rs := td.ResourceSpans().AppendEmpty()
				rs.Resource().Attributes().PutStr("service.name", "obsbench")
				spans := rs.ScopeSpans().AppendEmpty().Spans()
				for t := 0; t < spansPerReq/10; t++ {
					tid := pcommon.TraceID(mkRand16(rng))
					parent := pcommon.SpanID(mkRand8(rng))
					for s := 0; s < 10; s++ {
						sp := spans.AppendEmpty()
						sp.SetTraceID(tid)
						sp.SetSpanID(pcommon.SpanID(mkRand8(rng)))
						if s > 0 {
							sp.SetParentSpanID(parent)
						}
						sp.SetName(fmt.Sprintf("GET /res%d", rng.Intn(20)))
						sp.SetKind(ptrace.SpanKindServer)
						dur := time.Duration(1+rng.Intn(50)) * time.Millisecond
						now := time.Now()
						sp.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(-dur)))
						sp.SetEndTimestamp(pcommon.NewTimestampFromTime(now))
					}
				}
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				t0 := time.Now()
				_, err := cl.Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
				lat := time.Since(t0).Seconds() * 1000
				cancel()
				if err != nil {
					c.err()
					continue
				}
				c.done(lat, int64(spansPerReq), 0)
			}
		}(w)
	}
	wg.Wait()
	c.elapsed = duration
	return c
}

func mkRand16(rng *rand.Rand) (b [16]byte) {
	rng.Read(b[:])
	b[0] |= 0x01
	return b
}

func mkRand8(rng *rand.Rand) (b [8]byte) {
	rng.Read(b[:])
	b[0] |= 0x01
	return b
}

// ---- queries ---------------------------------------------------------------
