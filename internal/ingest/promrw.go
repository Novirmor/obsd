package ingest

import (
	"fmt"
	"io"
	"net/http"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"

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
	return decodeRemoteWrite(r, maxBytes, nil)
}

// DecodeRemoteWrite is the package function with the cache of known series:
// their Labels are nil, see Series.
func (s *Service) DecodeRemoteWrite(r *http.Request) (series []Series, meta []Metadata, size, rejected int, err error) {
	return decodeRemoteWrite(r, s.MaxBody, s.series)
}

func decodeRemoteWrite(r *http.Request, maxBytes int64, cache *seriesCache) (series []Series, meta []Metadata, size, rejected int, err error) {
	rawBuf := getRawBuf(r.ContentLength)
	defer putRawBuf(rawBuf)
	if _, err := io.Copy(rawBuf, io.LimitReader(r.Body, maxBytes+1)); err != nil {
		return nil, nil, 0, 0, err
	}
	raw := rawBuf.Bytes()
	if int64(len(raw)) > maxBytes {
		return nil, nil, 0, 0, fmt.Errorf("request body larger than %d bytes", maxBytes)
	}
	buf := raw
	if enc := r.Header.Get("Content-Encoding"); enc == "" || enc == "snappy" {
		if err := checkSnappyLen(raw, maxBytes); err != nil {
			return nil, nil, 0, 0, err
		}
		decPtr := getSnappyBuf()
		defer putSnappyBuf(decPtr)
		dec, err := snappy.Decode(*decPtr, raw)
		if err != nil {
			return nil, nil, 0, 0, fmt.Errorf("snappy: %w", err)
		}
		*decPtr = dec
		buf = dec
	}
	if IsRemoteWriteV2(r) {
		return decodeRemoteWriteV2(buf, len(raw))
	}
	return decodeRemoteWriteV1(buf, len(raw), cache)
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
	return FloatHistogramSample(hp.Timestamp, hp.ToFloatHistogram())
}

// FloatHistogramSample validates fh and converts it to the ingest/storage form.
func FloatHistogramSample(t int64, fh *histogram.FloatHistogram) (HistogramSample, error) {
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
