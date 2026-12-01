package ingest

import (
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// DecodeRemoteWrite parses a Prometheus remote-write 1.0 request body.
//
// Native histograms are converted to float-histogram form (absolute bucket
// counts), including NHCB (schema -53) and stale markers (Sum = StaleNaN).
// An invalid histogram rejects the whole request, as Prometheus' remote-write
// receiver does when an append fails: floats in the same request are not
// written. The number of rejected histogram samples is returned so the caller
// can add it to the rejected counter.
func DecodeRemoteWrite(r *http.Request, maxBytes int64) (series []Series, meta []Metadata, size, rejected int, err error) {
	ct := r.Header.Get("Content-Type")
	if strings.Contains(ct, "io.prometheus.write.v2") {
		return nil, nil, 0, 0, fmt.Errorf("remote write 2.0 is not supported; use protobuf_message: prometheus.WriteRequest")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, nil, 0, 0, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, nil, 0, 0, fmt.Errorf("request body larger than %d bytes", maxBytes)
	}
	buf := raw
	if enc := r.Header.Get("Content-Encoding"); enc == "" || enc == "snappy" {
		if err := checkSnappyLen(raw, maxBytes); err != nil {
			return nil, nil, 0, 0, err
		}
		if buf, err = snappy.Decode(nil, raw); err != nil {
			return nil, nil, 0, 0, fmt.Errorf("snappy: %w", err)
		}
	}
	var req prompb.WriteRequest
	if err := req.Unmarshal(buf); err != nil {
		return nil, nil, 0, 0, fmt.Errorf("protobuf: %w", err)
	}
	series = make([]Series, 0, len(req.Timeseries))
	var badSeries string
	var badErr error
	for _, ts := range req.Timeseries {
		ls := make(model.Labels, len(ts.Labels))
		for i, l := range ts.Labels {
			ls[i] = model.Label{Name: l.Name, Value: l.Value}
		}
		smps := make([]Sample, len(ts.Samples))
		for i, s := range ts.Samples {
			smps[i] = Sample{T: s.Timestamp, V: s.Value, Stale: value.IsStaleNaN(s.Value)}
		}
		hs := make([]HistogramSample, 0, len(ts.Histograms))
		for i := range ts.Histograms {
			hp := &ts.Histograms[i]
			h, err := RemoteHistogram(hp)
			if err != nil {
				// Keep checking the rest so the counter covers the request;
				// the whole request is rejected below.
				rejected++
				if badErr == nil {
					badSeries, badErr = ls.Normalize().String(), fmt.Errorf("histogram at %d: %w", hp.Timestamp, err)
				}
				continue
			}
			hs = append(hs, h)
		}
		series = append(series, Series{Labels: ls, Samples: smps, Histograms: hs})
	}
	if badErr != nil {
		return nil, nil, 0, rejected, fmt.Errorf("series %s has an invalid native histogram: %w", badSeries, badErr)
	}
	for _, m := range req.Metadata {
		meta = append(meta, Metadata{Metric: m.MetricFamilyName, Type: strings.ToLower(m.Type.String()), Unit: m.Unit, Help: m.Help})
	}
	return series, meta, len(raw), 0, nil
}

func spansOf(in []histogram.Span) []store.HistogramSpan {
	out := make([]store.HistogramSpan, len(in))
	for i, s := range in {
		out[i] = store.HistogramSpan{O: s.Offset, L: s.Length}
	}
	return out
}

// RemoteHistogram converts one remote-write histogram (integer or float) to
// the ingest/storage float form and validates it. Stale markers are detected
// by the Prometheus convention Sum = StaleNaN.
func RemoteHistogram(hp *prompb.Histogram) (HistogramSample, error) {
	return floatHistogramSample(hp.Timestamp, hp.ToFloatHistogram())
}

// floatHistogramSample validates fh and converts it to the ingest/storage
// form.
func floatHistogramSample(t int64, fh *histogram.FloatHistogram) (HistogramSample, error) {
	if err := fh.Validate(); err != nil {
		return HistogramSample{}, err
	}
	return HistogramSample{
		T:                t,
		Schema:           fh.Schema,
		ZeroThreshold:    fh.ZeroThreshold,
		ZeroCount:        fh.ZeroCount,
		Count:            fh.Count,
		Sum:              fh.Sum,
		CounterResetHint: uint8(fh.CounterResetHint),
		PosSpans:         spansOf(fh.PositiveSpans),
		PosBuckets:       fh.PositiveBuckets,
		NegSpans:         spansOf(fh.NegativeSpans),
		NegBuckets:       fh.NegativeBuckets,
		CustomValues:     fh.CustomValues,
		Stale:            value.IsStaleNaN(fh.Sum),
	}, nil
}
