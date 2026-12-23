//go:build duckdb_arrow

package ingest_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

func BenchmarkDecodeRemoteWrite(b *testing.B) {
	const numSeries = 500
	ts := make([]prompb.TimeSeries, numSeries)
	for i := range numSeries {
		ts[i] = prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "cluster", Value: "prod-eu-1"},
				{Name: "env", Value: "prod"},
				{Name: "handler", Value: fmt.Sprintf("/api/v1/route_%02d", i%20)},
				{Name: "instance", Value: fmt.Sprintf("10.0.%d.%d:8080", i/250, i%250)},
				{Name: "job", Value: "api-gateway"},
				{Name: "method", Value: "POST"},
				{Name: "status", Value: "200"},
			},
			Samples: []prompb.Sample{{Timestamp: 1700000000000 + int64(i), Value: float64(i) * 1.5}},
		}
	}
	wr := &prompb.WriteRequest{Timeseries: ts}
	raw, err := wr.Marshal()
	if err != nil {
		b.Fatal(err)
	}
	comp := snappy.Encode(nil, raw)
	run := func(b *testing.B, decode func(*http.Request) ([]ingest.Series, []ingest.Metadata, int, int, error)) {
		b.SetBytes(int64(len(comp)))
		b.ReportAllocs()
		for b.Loop() {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(comp))
			req.Header.Set("Content-Encoding", "snappy")
			series, _, _, _, err := decode(req)
			if err != nil || len(series) != numSeries {
				b.Fatalf("unexpected decode: len=%d err=%v", len(series), err)
			}
		}
	}
	b.Run("full", func(b *testing.B) {
		run(b, func(r *http.Request) ([]ingest.Series, []ingest.Metadata, int, int, error) {
			return ingest.DecodeRemoteWrite(r, 32<<20)
		})
	})
	b.Run("known", func(b *testing.B) {
		cfg, err := config.LoadPreset("small")
		if err != nil {
			b.Fatal(err)
		}
		run(b, ingest.NewService(cfg, nil, nil).DecodeRemoteWrite)
	})
}

func BenchmarkDecodeRemoteWriteV2(b *testing.B) {
	const numSeries = 500
	symbols := []string{"", "__name__", "http_requests_total", "cluster", "prod-eu-1", "env", "prod", "job", "api-gateway", "method", "POST", "status", "200"}
	ts := make([]writev2.TimeSeries, numSeries)
	for i := range numSeries {
		hIdx := uint32(len(symbols))
		symbols = append(symbols, "handler", fmt.Sprintf("/api/v1/route_%02d", i%20))
		iIdx := uint32(len(symbols))
		symbols = append(symbols, "instance", fmt.Sprintf("10.0.%d.%d:8080", i/250, i%250))
		ts[i] = writev2.TimeSeries{
			LabelsRefs: []uint32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, hIdx, hIdx + 1, iIdx, iIdx + 1},
			Samples:    []writev2.Sample{{Timestamp: 1700000000000 + int64(i), Value: float64(i) * 1.5}},
		}
	}
	wr := &writev2.Request{Symbols: symbols, Timeseries: ts}
	raw, err := wr.Marshal()
	if err != nil {
		b.Fatal(err)
	}
	comp := snappy.Encode(nil, raw)
	b.SetBytes(int64(len(comp)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(comp))
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")
		series, _, _, _, err := ingest.DecodeRemoteWrite(req, 32<<20)
		if err != nil || len(series) != numSeries {
			b.Fatalf("unexpected decode: len=%d err=%v", len(series), err)
		}
	}
}

func BenchmarkMetricsWriter(b *testing.B) {
	dir := b.TempDir()
	b.Setenv("OBSD_WAL_DIR", filepath.Join(dir, "wal"))
	cfg, err := config.LoadPreset("small")
	if err != nil {
		b.Fatal(err)
	}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "cat.sqlite")
	cfg.Limits.PerTenant.IngestRateBytes = 10 << 30
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.Open(context.Background(), cfg, log)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = st.Close(context.Background()) }()
	svc := ingest.NewService(cfg, st, log)

	const numSeries = 500
	series := make([]ingest.Series, numSeries)
	for i := range numSeries {
		series[i] = ingest.Series{
			Labels: model.Labels{
				{Name: "__name__", Value: "http_requests_total"},
				{Name: "cluster", Value: "prod-eu-1"},
				{Name: "env", Value: "prod"},
				{Name: "handler", Value: fmt.Sprintf("/api/v1/route_%02d", i%20)},
				{Name: "instance", Value: fmt.Sprintf("10.0.%d.%d:8080", i/250, i%250)},
				{Name: "job", Value: "api-gateway"},
			}.Normalize(),
			Samples: []ingest.Sample{{T: 1700000000000 + int64(i), V: float64(i)}},
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range series {
			series[j].Samples[0].T++
		}
		if _, err := svc.WriteSeries("default", series, nil, 16<<10); err != nil {
			b.Fatal(err)
		}
	}
}
