//go:build duckdb_arrow

package prom_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"github.com/novirmor/obsd/internal/api/prom"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/tenant"
)

func TestRemoteWriteV2Headers(t *testing.T) {
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "cat.sqlite")
	st, err := store.Open(t.Context(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close(t.Context()) })

	mux := http.NewServeMux()
	api := &prom.API{
		Engine: promql.NewEngine(st, promql.Options{}),
		Ingest: ingest.NewService(cfg, st, slog.New(slog.NewTextHandler(io.Discard, nil))),
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	api.RegisterWrite(mux, tenant.NewResolver(cfg.Auth).Middleware)

	reqMsg := &writev2.Request{
		Symbols: []string{"", "__name__", "rw2_counter", "rw2_hist"},
		Timeseries: []writev2.TimeSeries{
			{
				LabelsRefs: []uint32{1, 2},
				Samples:    []writev2.Sample{{Timestamp: 1000, Value: 7}, {Timestamp: 2000, Value: 8}},
			},
			{
				LabelsRefs: []uint32{1, 3},
				Histograms: []writev2.Histogram{writev2.FromIntHistogram(0, 1000, &histogram.Histogram{
					Schema: 0, Count: 2, Sum: 3, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{2},
				})},
			},
		},
	}
	raw, _ := reqMsg.Marshal()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")
	req.Header.Set("Content-Encoding", "snappy")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d (%s), want 204", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Prometheus-Remote-Write-Written-Samples"); got != "2" {
		t.Fatalf("Written-Samples = %q, want 2", got)
	}
	if got := rec.Header().Get("X-Prometheus-Remote-Write-Written-Histograms"); got != "1" {
		t.Fatalf("Written-Histograms = %q, want 1", got)
	}
	if got := rec.Header().Get("X-Prometheus-Remote-Write-Written-Exemplars"); got != "0" {
		t.Fatalf("Written-Exemplars = %q, want 0", got)
	}

	// Bad request must still carry zeroed Written-* headers.
	badReq := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader([]byte{0xff}))
	badReq.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")
	badReq.Header.Set("Content-Encoding", "snappy")
	badRec := httptest.NewRecorder()
	mux.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("bad status = %d, want 400", badRec.Code)
	}
	if got := badRec.Header().Get("X-Prometheus-Remote-Write-Written-Samples"); got != "0" {
		t.Fatalf("bad Written-Samples = %q, want 0", got)
	}
}
