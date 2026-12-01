package ingest

import (
	"bytes"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
)

func writeRequest(t *testing.T, wr *prompb.WriteRequest) *http.Request {
	t.Helper()
	raw, err := wr.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	return req
}

func intHistogram() *histogram.Histogram {
	return &histogram.Histogram{
		Schema:           1,
		Count:            2,
		Sum:              3.5,
		ZeroThreshold:    0.001,
		ZeroCount:        1,
		CounterResetHint: histogram.CounterReset,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []int64{1, 1},
	}
}

func floatHistogram() *histogram.FloatHistogram {
	return &histogram.FloatHistogram{
		Schema:           2,
		Count:            4,
		Sum:              5.5,
		ZeroThreshold:    0.002,
		ZeroCount:        2,
		CounterResetHint: histogram.GaugeType,
		PositiveSpans:    []histogram.Span{{Offset: -1, Length: 2}},
		PositiveBuckets:  []float64{1.5, 2.5},
		NegativeSpans:    []histogram.Span{{Offset: 0, Length: 1}},
		NegativeBuckets:  []float64{0.5},
	}
}

func TestDecodeRemoteWriteNativeHistograms(t *testing.T) {
	labels := []prompb.Label{{Name: "__name__", Value: "nh_metric"}, {Name: "job", Value: "test"}}
	wr := &prompb.WriteRequest{Timeseries: []prompb.TimeSeries{
		{
			Labels:     labels,
			Samples:    []prompb.Sample{{Timestamp: 1000, Value: 1}},
			Histograms: []prompb.Histogram{prompb.FromIntHistogram(1000, intHistogram())},
		},
		{
			Labels:     []prompb.Label{{Name: "__name__", Value: "nh_float"}},
			Histograms: []prompb.Histogram{prompb.FromFloatHistogram(2000, floatHistogram())},
		},
		{
			Labels:     []prompb.Label{{Name: "__name__", Value: "nh_stale"}},
			Histograms: []prompb.Histogram{prompb.FromFloatHistogram(3000, &histogram.FloatHistogram{Sum: math.Float64frombits(value.StaleNaN)})},
		},
	}}
	series, _, _, rejected, err := DecodeRemoteWrite(writeRequest(t, wr), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if rejected != 0 || len(series) != 3 {
		t.Fatalf("decoded series=%d rejected=%d", len(series), rejected)
	}
	intH := series[0].Histograms[0]
	if intH.Schema != 1 || intH.Count != 2 || intH.Sum != 3.5 || intH.CounterResetHint != uint8(histogram.CounterReset) {
		t.Fatalf("integer histogram fields: %+v", intH)
	}
	// Integer deltas become absolute counts: 1, then 2.
	if len(intH.PosBuckets) != 2 || intH.PosBuckets[0] != 1 || intH.PosBuckets[1] != 2 {
		t.Fatalf("integer deltas not converted to counts: %v", intH.PosBuckets)
	}
	floatH := series[1].Histograms[0]
	if floatH.CounterResetHint != uint8(histogram.GaugeType) || len(floatH.NegBuckets) != 1 || floatH.NegBuckets[0] != 0.5 {
		t.Fatalf("float histogram fields: %+v", floatH)
	}
	if !series[2].Histograms[0].Stale {
		t.Fatal("stale marker not detected")
	}
}

func TestDecodeRemoteWriteRejectsInvalidHistogram(t *testing.T) {
	for name, h := range map[string]*histogram.FloatHistogram{
		"negative count": {Schema: 0, Count: -1, Sum: 1},
		"bad spans":      {Schema: 0, Count: 1, Sum: 1, PositiveSpans: []histogram.Span{{Offset: 0, Length: 2}}, PositiveBuckets: []float64{1}},
	} {
		t.Run(name, func(t *testing.T) {
			wr := &prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
				Labels:     []prompb.Label{{Name: "__name__", Value: "nh_bad"}},
				Histograms: []prompb.Histogram{prompb.FromFloatHistogram(1000, h)},
			}}}
			series, _, _, rejected, err := DecodeRemoteWrite(writeRequest(t, wr), 1<<20)
			if err == nil {
				t.Fatal("expected a rejection")
			}
			if series != nil || rejected != 1 {
				t.Fatalf("series=%d rejected=%d, want 0 and 1", len(series), rejected)
			}
			if !strings.Contains(err.Error(), "nh_bad") || !strings.Contains(err.Error(), "invalid native histogram") {
				t.Fatalf("error does not name the series and the cause: %v", err)
			}
		})
	}
}

func TestDecodeRemoteWriteStillAcceptsFloats(t *testing.T) {
	wr := &prompb.WriteRequest{
		Timeseries: []prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: "up"}},
			Samples: []prompb.Sample{{Timestamp: 1000, Value: 1}},
		}},
		Metadata: []prompb.MetricMetadata{{MetricFamilyName: "up", Type: prompb.MetricMetadata_GAUGE}},
	}
	series, meta, size, rejected, err := DecodeRemoteWrite(writeRequest(t, wr), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if rejected != 0 || len(series) != 1 || len(meta) != 1 || size == 0 {
		t.Fatalf("decoded series=%d metadata=%d rejected=%d size=%d", len(series), len(meta), rejected, size)
	}
}
