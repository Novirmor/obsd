package ingest_test

import (
	"bytes"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"github.com/novirmor/obsd/internal/ingest"
)

func rw2HTTPRequest(t *testing.T, req *writev2.Request) *http.Request {
	t.Helper()
	raw, err := req.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	r.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")
	r.Header.Set("Content-Encoding", "snappy")
	return r
}

func TestDecodeRemoteWriteV2(t *testing.T) {
	intHist := &histogram.Histogram{
		Schema:          0,
		Count:           5,
		Sum:             12.5,
		ZeroThreshold:   0.01,
		ZeroCount:       1,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets: []int64{2, 2},
	}
	nhcbHist := &histogram.FloatHistogram{
		Schema:          histogram.CustomBucketsSchema,
		Count:           3,
		Sum:             4.5,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets: []float64{1, 2},
		CustomValues:    []float64{0.5, 2.0},
	}

	req := &writev2.Request{
		Symbols: []string{
			"",
			"__name__",
			"http_requests_total",
			"job",
			"api",
			"Total HTTP requests",
			"1",
			"req_duration_seconds",
			"Latency",
			"seconds",
			"nhcb_metric",
		},
		Timeseries: []writev2.TimeSeries{
			{
				LabelsRefs: []uint32{1, 2, 3, 4},
				Samples: []writev2.Sample{
					{Timestamp: 1000, Value: 42.5},
					{Timestamp: 2000, Value: math.Float64frombits(value.StaleNaN)},
				},
				Metadata: writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_COUNTER,
					HelpRef: 5,
					UnitRef: 6,
				},
			},
			{
				LabelsRefs: []uint32{1, 7, 3, 4},
				Histograms: []writev2.Histogram{
					writev2.FromIntHistogram(0, 3000, intHist),
				},
				Metadata: writev2.Metadata{
					Type:    writev2.Metadata_METRIC_TYPE_HISTOGRAM,
					HelpRef: 8,
					UnitRef: 9,
				},
			},
			{
				LabelsRefs: []uint32{1, 10},
				Histograms: []writev2.Histogram{
					writev2.FromFloatHistogram(0, 4000, nhcbHist),
				},
			},
		},
	}

	series, meta, _, rejected, err := ingest.DecodeRemoteWrite(rw2HTTPRequest(t, req), 1<<20)
	if err != nil || rejected != 0 {
		t.Fatalf("DecodeRemoteWrite v2: err=%v rejected=%d", err, rejected)
	}
	if len(series) != 3 {
		t.Fatalf("series len = %d, want 3", len(series))
	}
	if !series[0].Samples[1].Stale || series[0].Samples[0].V != 42.5 {
		t.Fatalf("unexpected float samples: %+v", series[0].Samples)
	}
	if len(series[1].Histograms) != 1 || series[1].Histograms[0].Sum != 12.5 {
		t.Fatalf("unexpected int histogram: %+v", series[1].Histograms)
	}
	if len(series[2].Histograms) != 1 || series[2].Histograms[0].Schema != histogram.CustomBucketsSchema {
		t.Fatalf("unexpected NHCB histogram: %+v", series[2].Histograms)
	}
	if len(meta) != 2 || meta[0].Type != "counter" || meta[0].Help != "Total HTTP requests" || meta[1].Unit != "seconds" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
}

func TestDecodeRemoteWriteV2Errors(t *testing.T) {
	t.Run("symbol_out_of_range", func(t *testing.T) {
		req := &writev2.Request{
			Symbols:    []string{"", "__name__"},
			Timeseries: []writev2.TimeSeries{{LabelsRefs: []uint32{1, 99}, Samples: []writev2.Sample{{Timestamp: 1000, Value: 1}}}},
		}
		if _, _, _, _, err := ingest.DecodeRemoteWrite(rw2HTTPRequest(t, req), 1<<20); err == nil {
			t.Fatal("expected error for out-of-range symbol ref")
		}
	})

	t.Run("odd_labels_refs", func(t *testing.T) {
		req := &writev2.Request{
			Symbols:    []string{"", "__name__"},
			Timeseries: []writev2.TimeSeries{{LabelsRefs: []uint32{1}, Samples: []writev2.Sample{{Timestamp: 1000, Value: 1}}}},
		}
		if _, _, _, _, err := ingest.DecodeRemoteWrite(rw2HTTPRequest(t, req), 1<<20); err == nil {
			t.Fatal("expected error for odd labels_refs")
		}
	})

	t.Run("invalid_histogram", func(t *testing.T) {
		req := &writev2.Request{
			Symbols: []string{"", "__name__", "bad_hist"},
			Timeseries: []writev2.TimeSeries{{
				LabelsRefs: []uint32{1, 2},
				Histograms: []writev2.Histogram{{
					Timestamp:     1000,
					Schema:        99, // invalid schema
					PositiveSpans: []writev2.BucketSpan{{Offset: 0, Length: 1}},
				}},
			}},
		}
		_, _, _, rejected, err := ingest.DecodeRemoteWrite(rw2HTTPRequest(t, req), 1<<20)
		if err == nil || rejected != 1 {
			t.Fatalf("got err=%v rejected=%d, want non-nil err and rejected=1", err, rejected)
		}
	})
}
