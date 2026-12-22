package ingest

import (
	"fmt"
	"math"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// The conversion below follows Prometheus' OTLP receiver
// (storage/remote/otlptranslator/prometheusremotewrite/histograms.go,
// v0.316.0, Apache-2.0), so that a native exponential histogram reads the
// same in obsd as in Prometheus.

// otlpZeroThreshold is what Prometheus 3.7, the conformance reference, stores
// (test/upstream/testdata). Prometheus v0.317.0 reads OTLP's zero_threshold
// instead; follow it when the reference and its fixtures move.
const otlpZeroThreshold = 1e-128

// ExpToNative converts a cumulative OTLP exponential histogram data point
// to a native histogram in the ingest/storage float form. Scales above 8
// are reduced to 8; scales below -4 are an error.
func ExpToNative(dp pmetric.ExponentialHistogramDataPoint) (HistogramSample, error) {
	scale := dp.Scale()
	if scale < histogram.ExponentialSchemaMin {
		return HistogramSample{}, fmt.Errorf("exponential histogram scale %d below %d", scale, histogram.ExponentialSchemaMin)
	}
	var scaleDown int32
	if scale > histogram.ExponentialSchemaMax {
		scaleDown = scale - histogram.ExponentialSchemaMax
		scale = histogram.ExponentialSchemaMax
	}
	pSpans, pDeltas := expBucketsLayout(dp.Positive().BucketCounts().AsRaw(), dp.Positive().Offset(), scaleDown)
	nSpans, nDeltas := expBucketsLayout(dp.Negative().BucketCounts().AsRaw(), dp.Negative().Offset(), scaleDown)
	h := &histogram.Histogram{
		// Prometheus sends UNKNOWN: OTLP gives no reliable reset signal.
		CounterResetHint: histogram.UnknownCounterReset,
		Schema:           scale,
		ZeroThreshold:    otlpZeroThreshold,
		ZeroCount:        dp.ZeroCount(),
		Count:            dp.Count(),
		PositiveSpans:    pSpans,
		PositiveBuckets:  pDeltas,
		NegativeSpans:    nSpans,
		NegativeBuckets:  nDeltas,
	}
	if dp.HasSum() {
		h.Sum = dp.Sum()
	}
	t := nsToMs(dp.Timestamp())
	if dp.Flags().NoRecordedValue() {
		// A stale marker: the buckets carry nothing, Sum is StaleNaN.
		h.Count, h.Sum = 0, math.Float64frombits(value.StaleNaN)
		fh := h.ToFloat(nil)
		return HistogramSample{
			T: t, Schema: fh.Schema, ZeroThreshold: fh.ZeroThreshold,
			CounterResetHint: uint8(fh.CounterResetHint), Sum: fh.Sum,
			PosSpans: spansOf(fh.PositiveSpans), PosBuckets: fh.PositiveBuckets,
			NegSpans: spansOf(fh.NegativeSpans), NegBuckets: fh.NegativeBuckets,
			Stale: true,
		}, nil
	}
	return FloatHistogramSample(t, h.ToFloat(nil))
}

// expBucketsLayout is Prometheus' convertBucketsLayout with adjustOffset:
// OTLP bucket i covers (base^i, base^(i+1)], a native bucket i covers
// (base^(i-1), base^i], so indexes move by one; scaleDown merges 2^scaleDown
// neighbours. Gaps of up to two buckets are filled with zeros, longer ones
// start a new span.
func expBucketsLayout(bucketCounts []uint64, offset, scaleDown int32) ([]histogram.Span, []int64) {
	if len(bucketCounts) == 0 {
		return nil, nil
	}
	var (
		spans     []histogram.Span
		deltas    []int64
		count     int64
		prevCount int64
	)
	appendDelta := func(count int64) {
		spans[len(spans)-1].Length++
		deltas = append(deltas, count-prevCount)
		prevCount = count
	}
	bucketIdx := offset>>scaleDown + 1
	lastIdx := bucketIdx - 1
	spans = append(spans, histogram.Span{Offset: offset>>scaleDown + 1})
	appendBucket := func() {
		gap := bucketIdx - lastIdx - 1
		if gap > 2 {
			spans = append(spans, histogram.Span{Offset: gap})
		} else {
			for range gap {
				appendDelta(0)
			}
		}
		appendDelta(count)
		lastIdx = bucketIdx
	}
	for i := range bucketCounts {
		next := (int32(i)+offset)>>scaleDown + 1
		if bucketIdx == next {
			count += int64(bucketCounts[i])
			continue
		}
		if count != 0 {
			appendBucket()
		}
		count = int64(bucketCounts[i])
		bucketIdx = next
	}
	appendBucket()
	return spans, deltas
}
