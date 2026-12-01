package promql

import (
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// The engine owns what AtFloatHistogram returns: it pools those objects and
// later copies other queries' samples into them. The stored samples must
// never be handed out.
func TestHistIteratorDoesNotAliasStoredSamples(t *testing.T) {
	stored := &histogram.FloatHistogram{
		Count: 4, Sum: 2, Schema: 0,
		PositiveSpans: []histogram.Span{{Offset: 0, Length: 2}}, PositiveBuckets: []float64{1, 3},
	}
	s := &histSeries{samples: promSamples([]samplePoint{{t: 1000, h: stored}})}

	read := func(buf *histogram.FloatHistogram) *histogram.FloatHistogram {
		it := s.Iterator(nil)
		if it.Next() != chunkenc.ValFloatHistogram {
			t.Fatal("want a float histogram")
		}
		ts, h := it.AtFloatHistogram(buf)
		if ts != 1000 {
			t.Fatalf("t = %d", ts)
		}
		return h
	}

	// Without a buffer: a copy, not the stored object.
	h := read(nil)
	if h == stored {
		t.Fatal("AtFloatHistogram(nil) returned the stored histogram")
	}
	h.Count, h.PositiveBuckets[0] = 99, 99

	// With a buffer, as the engine's pooled slots do: filled and returned.
	buf := &histogram.FloatHistogram{}
	if got := read(buf); got != buf {
		t.Fatal("AtFloatHistogram(buf) did not reuse the caller's buffer")
	}
	if buf.Count != 4 || buf.PositiveBuckets[0] != 1 {
		t.Fatalf("buffer = %+v, want the stored sample", buf)
	}
	// The engine copies another query's sample into a pooled slot.
	(&histogram.FloatHistogram{Count: 7, PositiveBuckets: []float64{7}}).CopyTo(buf)

	if stored.Count != 4 || stored.PositiveBuckets[0] != 1 || stored.PositiveBuckets[1] != 3 {
		t.Fatalf("stored sample changed: %+v", stored)
	}
}

// The engine's result is released to its pools on Close; the converted
// result must not keep the engine's histograms.
func TestConvertPromValueCopiesHistograms(t *testing.T) {
	h := &histogram.FloatHistogram{Count: 4, PositiveBuckets: []float64{4}}
	res, err := convertPromValue(promqlref.Matrix{{Histograms: []promqlref.HPoint{{T: 1, H: h}}}})
	if err != nil {
		t.Fatal(err)
	}
	vec, err := convertPromValue(promqlref.Vector{{T: 1, H: h}})
	if err != nil {
		t.Fatal(err)
	}
	(&histogram.FloatHistogram{Count: 7, PositiveBuckets: []float64{7}}).CopyTo(h) // reused by another query
	for _, r := range []*Result{res, vec} {
		if got := r.Series[0].Histograms[0].H; got == h || got.Count != 4 || got.PositiveBuckets[0] != 4 {
			t.Fatalf("converted histogram aliases the engine's: %+v", got)
		}
	}
}
