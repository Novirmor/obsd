package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

func newHAProxy(t *testing.T, upstreams []string) *httptest.Server {
	t.Helper()
	var rr atomic.Uint64
	cl := &http.Client{Timeout: 5 * time.Second}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		startIdx := int(rr.Add(1)-1) % len(upstreams)
		var lastErr error
		for attempt := range len(upstreams) {
			target := upstreams[(startIdx+attempt)%len(upstreams)]
			req, err := http.NewRequestWithContext(r.Context(), r.Method, target+r.URL.RequestURI(), bytes.NewReader(body))
			if err != nil {
				lastErr = err
				continue
			}
			for k, vals := range r.Header {
				for _, v := range vals {
					req.Header.Add(k, v)
				}
			}
			resp, err := cl.Do(req)
			if err != nil {
				lastErr = err
				continue
			}
			respBody, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable {
				lastErr = fmt.Errorf("upstream %s returned 503", target)
				continue
			}
			for k, vals := range resp.Header {
				for _, v := range vals {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(respBody)
			return
		}
		http.Error(w, fmt.Sprintf("all upstreams failed: %v", lastErr), http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestMultiIngesterHA(t *testing.T) {
	ingEnv := os.Getenv("OBS_E2E_HA_INGESTERS")
	if ingEnv == "" {
		t.Skip("run via task test:e2e-ha")
	}
	ingesters := strings.Split(ingEnv, ",")
	queriers := strings.Split(os.Getenv("OBS_E2E_HA_QUERIERS"), ",")
	project := os.Getenv("OBS_E2E_HA_PROJECT")
	composeFile := os.Getenv("OBS_E2E_HA_COMPOSE")
	if len(ingesters) != 3 || len(queriers) != 2 || project == "" || composeFile == "" {
		t.Fatalf("invalid HA env: ingesters=%v queriers=%v project=%q compose=%q", ingesters, queriers, project, composeFile)
	}

	ingProxy := newHAProxy(t, ingesters)
	qryProxy := newHAProxy(t, queriers)
	ingClient := &http.Client{Timeout: 10 * time.Second}
	qryClient := &http.Client{Timeout: 15 * time.Second}

	baseTS := time.Now().Add(-2 * time.Minute).Truncate(time.Second)
	floatJob := "ha_float_" + runID
	nhJob := "ha_nh_" + runID
	logJob := "ha_logs_" + runID
	traceSvc := "ha_svc_" + runID

	const (
		totalBatches    = 60
		floatSeries     = 4
		nhSeries        = 2
		logsPerBatch    = 90 // 60 * 90 = 5,400 lines (> 5,000 Loki page limit)
		tracesPerBatch  = 1
		spansPerTrace   = 2
		expectedFloats  = totalBatches * floatSeries
		expectedNH      = totalBatches * nhSeries
		expectedLogs    = totalBatches * logsPerBatch
		expectedTraces  = totalBatches * tracesPerBatch
		expectedSpanCnt = expectedTraces * spansPerTrace
	)

	// Start concurrent reader goroutine exercising PromQL, LogQL and Jaeger across the crash.
	readCtx, stopReads := context.WithCancel(context.Background())
	defer stopReads()
	var readErrors atomic.Int64
	var lastReadErr atomic.Value
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		checkGet := func(path string) {
			req, _ := http.NewRequestWithContext(readCtx, http.MethodGet, qryProxy.URL+path, nil)
			resp, err := qryClient.Do(req)
			if err != nil {
				if readCtx.Err() != nil {
					return
				}
				readErrors.Add(1)
				lastReadErr.Store(err.Error())
				return
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				readErrors.Add(1)
				lastReadErr.Store(fmt.Sprintf("%s -> %d: %s", path, resp.StatusCode, string(body)))
			}
		}
		promPath := "/api/v1/query?query=" + url.QueryEscape(fmt.Sprintf(`sum(count_over_time({job=%q}[15m]))`, floatJob))
		nhPath := "/api/v1/query?query=" + url.QueryEscape(fmt.Sprintf(`sum(histogram_count(last_over_time({job=%q}[15m])))`, nhJob))
		lokiPath := fmt.Sprintf("/loki/api/v1/query_range?query=%s&start=%d&end=%d&limit=100",
			url.QueryEscape(fmt.Sprintf(`{job=%q}`, logJob)), baseTS.Add(-time.Minute).UnixNano(), time.Now().Add(time.Minute).UnixNano())
		jaegerPath := fmt.Sprintf("/api/traces?service=%s&limit=100", url.QueryEscape(traceSvc))
		for {
			select {
			case <-readCtx.Done():
				return
			default:
			}
			checkGet(promPath)
			checkGet(nhPath)
			checkGet(lokiPath)
			checkGet(jaegerPath)
			time.Sleep(150 * time.Millisecond)
		}
	}()

	var killed atomic.Bool
	for batch := range totalBatches {
		ts := baseTS.Add(time.Duration(batch) * time.Second)

		// 1. Float + native histogram Prometheus remote write.
		var wr prompb.WriteRequest
		for s := range floatSeries {
			wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
				Labels: []prompb.Label{
					{Name: "__name__", Value: "ha_requests_total"},
					{Name: "job", Value: floatJob},
					{Name: "shard", Value: fmt.Sprintf("s-%d", s)},
				},
				Samples: []prompb.Sample{{Timestamp: ts.UnixMilli(), Value: float64(batch + 1)}},
			})
		}
		for s := range nhSeries {
			wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
				Labels: []prompb.Label{
					{Name: "__name__", Value: "ha_latency_seconds"},
					{Name: "job", Value: nhJob},
					{Name: "shard", Value: fmt.Sprintf("nh-%d", s)},
				},
				Histograms: []prompb.Histogram{{
					Timestamp:      ts.UnixMilli(),
					Schema:         0,
					Count:          &prompb.Histogram_CountInt{CountInt: 2},
					Sum:            1.0,
					PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 2}},
					PositiveDeltas: []int64{1, 0},
				}},
			})
		}
		rawProm, _ := wr.Marshal()
		reqProm, _ := http.NewRequest(http.MethodPost, ingProxy.URL+"/api/v1/write", bytes.NewReader(snappy.Encode(nil, rawProm)))
		reqProm.Header.Set("Content-Type", "application/x-protobuf")
		reqProm.Header.Set("Content-Encoding", "snappy")
		respProm, err := ingClient.Do(reqProm)
		if err != nil || respProm.StatusCode != http.StatusNoContent {
			t.Fatalf("prom write batch %d failed: err=%v resp=%v", batch, err, respProm)
		}
		_ = respProm.Body.Close()

		// 2. Logs push (90 lines per batch across 6 streams).
		var streams []map[string]any
		for st := range 6 {
			var vals [][]string
			for l := range logsPerBatch / 6 {
				lineTS := ts.Add(time.Duration(st*20+l) * time.Millisecond).UnixNano()
				vals = append(vals, []string{strconv.FormatInt(lineTS, 10), fmt.Sprintf("ha-log-b%d-s%d-l%d", batch, st, l)})
			}
			streams = append(streams, map[string]any{
				"stream": map[string]string{"job": logJob, "stream": fmt.Sprintf("st-%d", st)},
				"values": vals,
			})
		}
		rawLoki, _ := json.Marshal(map[string]any{"streams": streams})
		respLoki, err := ingClient.Post(ingProxy.URL+"/loki/api/v1/push", "application/json", bytes.NewReader(rawLoki))
		if err != nil || respLoki.StatusCode != http.StatusNoContent {
			t.Fatalf("loki push batch %d failed: err=%v resp=%v", batch, err, respLoki)
		}
		_ = respLoki.Body.Close()

		// 3. Traces push (1 trace × 2 spans per batch).
		td := ptrace.NewTraces()
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", traceSvc)
		spans := rs.ScopeSpans().AppendEmpty().Spans()
		var tid [16]byte
		tid[0] = byte(batch + 1)
		tid[15] = 0xab
		for spIdx := range spansPerTrace {
			sp := spans.AppendEmpty()
			sp.SetTraceID(tid)
			var sid [8]byte
			sid[0] = byte(batch + 1)
			sid[7] = byte(spIdx + 1)
			sp.SetSpanID(sid)
			sp.SetName(fmt.Sprintf("ha-op-%d-%d", batch, spIdx))
			sp.SetStartTimestamp(pcommon.NewTimestampFromTime(ts))
			sp.SetEndTimestamp(pcommon.NewTimestampFromTime(ts.Add(2 * time.Millisecond)))
		}
		otlpReq := ptraceotlp.NewExportRequestFromTraces(td)
		rawTrace, _ := otlpReq.MarshalProto()
		respTrace, err := ingClient.Post(ingProxy.URL+"/otlp/v1/traces", "application/x-protobuf", bytes.NewReader(rawTrace))
		if err != nil || respTrace.StatusCode != http.StatusOK {
			t.Fatalf("otlp trace batch %d failed: err=%v resp=%v", batch, err, respTrace)
		}
		_ = respTrace.Body.Close()

		// Kill ingester-2 mid-stream with SIGKILL.
		if batch == totalBatches/3 && !killed.Swap(true) {
			t.Log("killing ingester-2 with SIGKILL mid-stream")
			cmd := exec.Command("docker", "compose", "-f", composeFile, "-p", project, "kill", "-s", "KILL", "ingester-2")
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("SIGKILL ingester-2 failed: %v (%s)", err, string(out))
			}
		}
	}

	stopReads()
	readerWG.Wait()
	if errs := readErrors.Load(); errs > 0 {
		t.Fatalf("concurrent read queries had %d errors during crash/takeover; last=%v", errs, lastReadErr.Load())
	}

	// Wait for orphan WAL takeover to settle and assert exact 1× counts on all 3 signals.
	queryScalar := func(promql string) (int, error) {
		resp, err := qryClient.Get(qryProxy.URL + "/api/v1/query?query=" + url.QueryEscape(promql))
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		var out struct {
			Status string `json:"status"`
			Data   struct {
				Result []struct {
					Value [2]any `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return 0, err
		}
		if out.Status != "success" || len(out.Data.Result) == 0 {
			return 0, fmt.Errorf("status=%s len=%d", out.Status, len(out.Data.Result))
		}
		vStr, _ := out.Data.Result[0].Value[1].(string)
		f, err := strconv.ParseFloat(vStr, 64)
		return int(f + 0.5), err
	}

	countPagedLogs := func() (int, error) {
		startNs := baseTS.Add(-time.Minute).UnixNano()
		endNs := baseTS.Add(10 * time.Minute).UnixNano()
		total := 0
		for {
			u := fmt.Sprintf("%s/loki/api/v1/query_range?query=%s&start=%d&end=%d&limit=5000&direction=forward",
				qryProxy.URL, url.QueryEscape(fmt.Sprintf(`{job=%q}`, logJob)), startNs, endNs)
			resp, err := qryClient.Get(u)
			if err != nil {
				return 0, err
			}
			var out struct {
				Status string `json:"status"`
				Data   struct {
					Result []struct {
						Values [][2]string `json:"values"`
					} `json:"result"`
				} `json:"data"`
			}
			err = json.NewDecoder(resp.Body).Decode(&out)
			_ = resp.Body.Close()
			if err != nil {
				return 0, err
			}
			pageCount := 0
			var maxTS int64
			for _, st := range out.Data.Result {
				pageCount += len(st.Values)
				for _, v := range st.Values {
					ts, _ := strconv.ParseInt(v[0], 10, 64)
					if ts > maxTS {
						maxTS = ts
					}
				}
			}
			total += pageCount
			if pageCount < 5000 || maxTS <= startNs {
				break
			}
			startNs = maxTS + 1
		}
		return total, nil
	}

	countTraces := func() (int, int, error) {
		u := fmt.Sprintf("%s/api/traces?service=%s&limit=200", qryProxy.URL, url.QueryEscape(traceSvc))
		resp, err := qryClient.Get(u)
		if err != nil {
			return 0, 0, err
		}
		defer resp.Body.Close()
		var out struct {
			Data []struct {
				Spans []any `json:"spans"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return 0, 0, err
		}
		spans := 0
		for _, tr := range out.Data {
			spans += len(tr.Spans)
		}
		return len(out.Data), spans, nil
	}

	deadline := time.Now().Add(20 * time.Second)
	for {
		floats, fErr := queryScalar(fmt.Sprintf(`sum(count_over_time({job=%q}[15m]))`, floatJob))
		nh, nhErr := queryScalar(fmt.Sprintf(`sum(count_over_time({job=%q}[15m]))`, nhJob))
		logs, lErr := countPagedLogs()
		traces, spans, tErr := countTraces()
		if fErr == nil && nhErr == nil && lErr == nil && tErr == nil &&
			floats == expectedFloats && nh == expectedNH && logs == expectedLogs &&
			traces == expectedTraces && spans == expectedSpanCnt {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("HA convergence mismatch: floats=%d/%d (err=%v), nh=%d/%d (err=%v), logs=%d/%d (err=%v), traces=%d/%d spans=%d/%d (err=%v)",
				floats, expectedFloats, fErr, nh, expectedNH, nhErr, logs, expectedLogs, lErr, traces, expectedTraces, spans, expectedSpanCnt, tErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}
