//go:build duckdb_arrow

package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

type testIngester struct {
	srv *server.Server
	hs  *httptest.Server
}

func startPeerIngester(t *testing.T, dir, redisAddr, nodeID string) testIngester {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + ln.Addr().String()
	t.Setenv("OBSD_WAL_DIR", "off")
	t.Setenv("OBSD_REDIS_ADDR", redisAddr)
	t.Setenv("OBSD_ADVERTISE_URL", url)
	t.Setenv("OBSD_NODE_ID", nodeID)
	t.Setenv("OBSD_LEASE_HEARTBEAT", "100ms")
	t.Setenv("OBSD_LEASE_TTL", "2s")
	t.Setenv("OBSD_PEER_FORWARD", "on")
	t.Setenv("OBSD_PEER_FORWARD_TIMEOUT", "500ms")

	cfg := testutil.Config(t)
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.sqlite")
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Roles = []string{"ingest"}

	s, err := server.New(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	hs := &httptest.Server{
		Listener: ln,
		Config:   &http.Server{Handler: s.Handler()},
	}
	hs.Start()
	t.Cleanup(func() {
		hs.Close()
		_ = s.Store.Close(context.Background())
	})
	return testIngester{srv: s, hs: hs}
}

func postPromWrite(t *testing.T, baseURL string, wr prompb.WriteRequest) int {
	t.Helper()
	raw, err := wr.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func postLokiJSON(t *testing.T, baseURL string, body string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/loki/api/v1/push", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func makeTraceBatch(nTraces int, ts time.Time) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "checkout")
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	for i := range nTraces {
		var tid [16]byte
		tid[0] = byte(i + 1)
		tid[15] = byte(i + 1)
		for s := range 2 {
			sp := spans.AppendEmpty()
			sp.SetTraceID(tid)
			var sid [8]byte
			sid[0] = byte(i + 1)
			sid[7] = byte(s + 1)
			sp.SetSpanID(sid)
			sp.SetName(fmt.Sprintf("op-%d-%d", i, s))
			sp.SetStartTimestamp(pcommon.NewTimestampFromTime(ts))
			sp.SetEndTimestamp(pcommon.NewTimestampFromTime(ts.Add(time.Millisecond)))
		}
	}
	return td
}

func TestPeerForwardingMetricsLogsTracesAndSingleHop(t *testing.T) {
	dir := t.TempDir()
	mr := miniredis.RunT(t)
	ctx := t.Context()

	ings := []testIngester{
		startPeerIngester(t, dir, mr.Addr(), "ing-0"),
		startPeerIngester(t, dir, mr.Addr(), "ing-1"),
		startPeerIngester(t, dir, mr.Addr(), "ing-2"),
	}
	// Ensure ing[0] refreshes its peer discovery cache to see all 3 nodes.
	ings[0].srv.Store.InvalidateCluster()

	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	// 1. Metrics: 18 float series + 1 stale sample + 1 native histogram series.
	var wr prompb.WriteRequest
	for i := range 18 {
		val := float64(i + 1)
		if i == 0 {
			val = math.Float64frombits(value.StaleNaN)
		}
		wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "instance", Value: fmt.Sprintf("host-%02d", i)},
			},
			Samples: []prompb.Sample{{Timestamp: ts.UnixMilli(), Value: val}},
		})
	}
	wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
		Labels: []prompb.Label{{Name: "__name__", Value: "rpc_duration_seconds"}},
		Histograms: []prompb.Histogram{{
			Timestamp:      ts.UnixMilli(),
			Schema:         0,
			Count:          &prompb.Histogram_CountInt{CountInt: 3},
			Sum:            1.5,
			PositiveSpans:  []prompb.BucketSpan{{Offset: 0, Length: 2}},
			PositiveDeltas: []int64{1, 1},
		}},
	})
	if code := postPromWrite(t, ings[0].hs.URL, wr); code != http.StatusNoContent {
		t.Fatalf("prom write status = %d, want 204", code)
	}

	// 2. Logs: 12 distinct streams.
	var streams []map[string]any
	for i := range 12 {
		streams = append(streams, map[string]any{
			"stream": map[string]string{"app": "web", "shard": fmt.Sprintf("s-%02d", i)},
			"values": [][]string{{fmt.Sprintf("%d", ts.UnixNano()), fmt.Sprintf("line-%d", i)}},
		})
	}
	lokiPayload, _ := json.Marshal(map[string]any{"streams": streams})
	if code := postLokiJSON(t, ings[0].hs.URL, string(lokiPayload)); code != http.StatusNoContent {
		t.Fatalf("loki push status = %d, want 204", code)
	}

	// 3. Traces: 12 traces × 2 spans = 24 spans.
	td := makeTraceBatch(12, ts)
	if _, err := ings[0].srv.Ingest.OTLPTraces(ctx, "default", td, 1024); err != nil {
		t.Fatalf("OTLPTraces: %v", err)
	}

	stats := ings[0].srv.Ingest.Router.Stats()
	for _, sig := range []string{store.SignalMetrics, store.SignalLogs, store.SignalTraces} {
		if stats[sig]["ok"] == 0 || stats[sig]["error"] != 0 || stats[sig]["local_fallback"] != 0 {
			t.Fatalf("router stats[%s] = %v, want ok>0 error=0 local_fallback=0", sig, stats[sig])
		}
	}

	// Verify fan-out touched multiple ingesters before flush, and traces kept
	// pairs of spans together on the same ingester (even span counts per node).
	var nonEmptyNodes int
	for _, ing := range ings {
		hr := ing.srv.Store.HotRows()
		if hr[store.SignalMetrics]+hr[store.SignalLogs]+hr[store.SignalTraces] > 0 {
			nonEmptyNodes++
		}
		if hr[store.SignalTraces]%2 != 0 {
			t.Fatalf("trace spans split across nodes: hot spans = %d", hr[store.SignalTraces])
		}
	}
	if nonEmptyNodes < 2 {
		t.Fatalf("nonEmptyNodes = %d, want >= 2 (writes should shard across peers)", nonEmptyNodes)
	}

	// Flush all 3 ingesters and verify exact 1× counts in DuckLake.
	for _, ing := range ings {
		if err := ing.srv.Store.Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}
	assertLakeCount := func(table string, want int) {
		t.Helper()
		var got int
		if err := ings[0].srv.Store.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake."+table).Scan(&got); err != nil || got != want {
			t.Fatalf("lake.%s count = %d (err=%v), want %d", table, got, err, want)
		}
	}
	assertLakeCount("metrics_samples", 18)
	assertLakeCount("metrics_series", 19) // 18 float + 1 histogram series, exact 1×
	assertLakeCount("metrics_histograms", 1)
	assertLakeCount("logs", 12)
	assertLakeCount("spans", 24)

	// Single-hop guard: sending directly to /internal/v1/ingest/metrics with
	// X-Obsd-Peer-Forward: 1 must store locally on ing[0] without re-forwarding.
	okBefore := ings[0].srv.Ingest.Router.Stats()[store.SignalMetrics]["ok"]
	payload, err := ingest.EncodePeerMetrics(ingest.PeerMetricsPayload{
		Tenant: "default",
		Series: []ingest.Series{{
			Labels:  model.Labels{{Name: "__name__", Value: "single_hop_metric"}, {Name: "k", Value: "v"}},
			Samples: []ingest.Sample{{T: ts.UnixMilli(), V: 42}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPost, ings[0].hs.URL+"/internal/v1/ingest/metrics", bytes.NewReader(payload))
	req.Header.Set(ingest.PeerForwardHeader, "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("single-hop internal write status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()
	if got := ings[0].srv.Ingest.Router.Stats()[store.SignalMetrics]["ok"]; got != okBefore {
		t.Fatalf("single-hop request re-forwarded (ok went from %d to %d)", okBefore, got)
	}
}

func TestPeerForwardingLocalFallbackOnDeadOrDrainingPeer(t *testing.T) {
	dir := t.TempDir()
	mr := miniredis.RunT(t)
	ctx := t.Context()

	ings := []testIngester{
		startPeerIngester(t, dir, mr.Addr(), "ing-fb-0"),
		startPeerIngester(t, dir, mr.Addr(), "ing-fb-1"),
		startPeerIngester(t, dir, mr.Addr(), "ing-fb-2"),
	}
	ings[0].srv.Store.InvalidateCluster()

	// Make ing[1] unreachable and ing[2] draining (503).
	ings[1].hs.Close()
	ings[2].srv.Store.BeginDrain(ctx)

	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	var wr prompb.WriteRequest
	for i := range 20 {
		wr.Timeseries = append(wr.Timeseries, prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "fb_metric"},
				{Name: "i", Value: fmt.Sprintf("%02d", i)},
			},
			Samples: []prompb.Sample{{Timestamp: ts.UnixMilli(), Value: float64(i)}},
		})
	}
	if code := postPromWrite(t, ings[0].hs.URL, wr); code != http.StatusNoContent {
		t.Fatalf("prom write during dead/draining peers = %d, want 204", code)
	}

	var streams []map[string]any
	for i := range 15 {
		streams = append(streams, map[string]any{
			"stream": map[string]string{"app": "fb", "s": fmt.Sprintf("%02d", i)},
			"values": [][]string{{fmt.Sprintf("%d", ts.UnixNano()), "ok"}},
		})
	}
	lokiPayload, _ := json.Marshal(map[string]any{"streams": streams})
	if code := postLokiJSON(t, ings[0].hs.URL, string(lokiPayload)); code != http.StatusNoContent {
		t.Fatalf("loki push during dead/draining peers = %d, want 204", code)
	}

	st := ings[0].srv.Ingest.Router.Stats()
	if st[store.SignalMetrics]["local_fallback"] == 0 || st[store.SignalLogs]["local_fallback"] == 0 {
		t.Fatalf("expected local_fallback > 0 for metrics and logs, got %v", st)
	}

	if err := ings[0].srv.Store.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var samples, logs int
	if err := ings[0].srv.Store.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_samples").Scan(&samples); err != nil || samples != 20 {
		t.Fatalf("samples = %d (err=%v), want 20", samples, err)
	}
	if err := ings[0].srv.Store.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.logs").Scan(&logs); err != nil || logs != 15 {
		t.Fatalf("logs = %d (err=%v), want 15", logs, err)
	}
}

func TestPeerForwardingDoesNotFallbackOnClientRejection(t *testing.T) {
	dir := t.TempDir()
	mr := miniredis.RunT(t)
	ctx := t.Context()

	ing := startPeerIngester(t, dir, mr.Addr(), "ing-rej-0")

	// Register a fake peer that returns 400 Bad Request on /internal/v1/ingest/logs.
	fakePeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		http.Error(w, "invalid label value", http.StatusBadRequest)
	}))
	t.Cleanup(fakePeer.Close)

	entry, _ := json.Marshal(store.IngesterEntry{
		URL:    fakePeer.URL,
		State:  "active",
		BeatMs: time.Now().UnixMilli(),
	})
	mr.HSet("obsd:ingesters", "ing-rej-fake", string(entry))
	ing.srv.Store.InvalidateCluster()

	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	var b store.Batch
	for i := range 20 {
		rec := &store.LogRecord{
			Tenant: "default", Ts: ts, ObservedTs: ts,
			StreamID: uint64(i + 1), ServiceName: "svc",
			Labels: model.Labels{{Name: "service_name", Value: "svc"}},
			Body:   "msg",
		}
		b.Add(store.Logs, store.LogRow(rec))
		b.Bytes += 100
	}
	err := ing.srv.Ingest.WriteLogs(ctx, &b, 20)
	if !errors.Is(err, ingest.ErrBadRequest) {
		t.Fatalf("WriteLogs err = %v, want ErrBadRequest (no local fallback)", err)
	}
	st := ing.srv.Ingest.Router.Stats()[store.SignalLogs]
	if st["local_fallback"] != 0 || st["error"] == 0 {
		t.Fatalf("logs router stats = %v, want local_fallback=0 error>0", st)
	}
}
