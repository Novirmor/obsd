//go:build duckdb_arrow

package ingest_test

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/prompb"

	"github.com/novirmor/obsd/internal/ingest"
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
	b.SetBytes(int64(len(comp)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(comp))
		req.Header.Set("Content-Encoding", "snappy")
		series, _, _, _, err := ingest.DecodeRemoteWrite(req, 32<<20)
		if err != nil || len(series) != numSeries {
			b.Fatalf("unexpected decode: len=%d err=%v", len(series), err)
		}
	}
}
