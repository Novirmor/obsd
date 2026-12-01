package testutil

import (
	"time"

	"github.com/prometheus/prometheus/model/histogram"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// A native-histogram differential dataset, separate from GenPromData so the
// committed float datasets and fixtures stay byte-identical.

// GenHistPoint is one native-histogram point, or a stale marker when Stale.
type GenHistPoint struct {
	T     int64
	H     *histogram.FloatHistogram
	Stale bool
}

// GenHistSeries carries both sample types for one label set, in time order.
type GenHistSeries struct {
	Ls     model.Labels
	Floats []ingest.Sample
	Hists  []GenHistPoint
}

// GenPromHistData builds deterministic native-histogram data covering counter
// resets, schema changes, NHCB (schema -53), stale markers and a series that
// switches between float and histogram samples.
func GenPromHistData() []GenHistSeries {
	start := PromT0
	const dur = 30 * time.Minute
	step := 15 * time.Second
	steps := int(dur / step)

	hist := func(schema int32, counts []float64, zero, sum float64) *histogram.FloatHistogram {
		h := &histogram.FloatHistogram{
			Schema:          schema,
			ZeroThreshold:   0.001,
			ZeroCount:       zero,
			PositiveSpans:   []histogram.Span{{Offset: 0, Length: uint32(len(counts))}},
			PositiveBuckets: append([]float64(nil), counts...),
		}
		h.Count = zero
		for _, c := range counts {
			h.Count += c
		}
		h.Sum = sum
		return h
	}

	var out []GenHistSeries
	for _, instance := range []string{"host-0:9100", "host-1:9100"} {
		ls := model.Labels{{Name: "__name__", Value: "demo_nh_seconds"}, {Name: "job", Value: "api"}, {Name: "instance", Value: instance}}.Normalize()
		g := GenHistSeries{Ls: ls}
		var count float64
		for i := 0; i < steps; i++ {
			t := start.Add(time.Duration(i) * step).UnixMilli()
			if i%40 == 0 {
				count = 0 // counter reset
			}
			count += float64(3 + i%5)
			schema := int32(1)
			switch {
			case i >= steps/2 && i < 3*steps/4:
				schema = 0
			case i >= 3*steps/4:
				schema = -1
			}
			base := count / 4
			g.Hists = append(g.Hists, GenHistPoint{
				T: t,
				H: hist(schema, []float64{base, base * 2, base * 3, base * 4}, base/2, count*1.5),
			})
			if i == 2*steps/3 {
				g.Hists = append(g.Hists, GenHistPoint{T: t + int64(step/time.Millisecond)/2, Stale: true})
			}
		}
		out = append(out, g)
	}

	// NHCB: custom bucket boundaries (schema -53).
	ls := model.Labels{{Name: "__name__", Value: "demo_nh_custom_seconds"}, {Name: "job", Value: "api"}, {Name: "instance", Value: "host-0:9100"}}.Normalize()
	nhcb := GenHistSeries{Ls: ls}
	for i := 0; i < steps; i++ {
		t := start.Add(time.Duration(i) * step).UnixMilli()
		n := float64(i + 1)
		nhcb.Hists = append(nhcb.Hists, GenHistPoint{T: t, H: &histogram.FloatHistogram{
			Schema:          -53,
			Count:           6 * n,
			Sum:             17 * n,
			CustomValues:    []float64{0.1, 1, 10},
			PositiveSpans:   []histogram.Span{{Offset: 0, Length: 3}},
			PositiveBuckets: []float64{n, 2 * n, 3 * n},
		}})
	}
	out = append(out, nhcb)

	// A series that starts as a float gauge, turns into a histogram, goes
	// stale, and turns back into a float.
	ls = model.Labels{{Name: "__name__", Value: "demo_nh_mixed"}, {Name: "job", Value: "api"}, {Name: "instance", Value: "host-0:9100"}}.Normalize()
	mixed := GenHistSeries{Ls: ls}
	mid, switchBack := steps/2, 3*steps/4
	for i := 0; i < steps; i++ {
		t := start.Add(time.Duration(i) * step).UnixMilli()
		switch {
		case i < mid:
			mixed.Floats = append(mixed.Floats, ingest.Sample{T: t, V: float64(i) / 10})
		case i == mid:
			mixed.Floats = append(mixed.Floats, ingest.Sample{T: t, Stale: true})
		case i < switchBack:
			n := float64(i - mid + 1)
			mixed.Hists = append(mixed.Hists, GenHistPoint{T: t, H: hist(0, []float64{n, n, n}, n, 4*n)})
		case i == switchBack:
			mixed.Hists = append(mixed.Hists, GenHistPoint{T: t, Stale: true})
		default:
			mixed.Floats = append(mixed.Floats, ingest.Sample{T: t, V: float64(i)})
		}
	}
	out = append(out, mixed)
	return out
}

// IngestHistogram converts a generated histogram point into the ingest form.
func IngestHistogram(p GenHistPoint) ingest.HistogramSample {
	if p.Stale {
		return ingest.HistogramSample{T: p.T, Stale: true}
	}
	h := p.H
	spans := func(in []histogram.Span) []store.HistogramSpan {
		out := make([]store.HistogramSpan, len(in))
		for i, s := range in {
			out[i] = store.HistogramSpan{O: s.Offset, L: s.Length}
		}
		return out
	}
	return ingest.HistogramSample{
		T: p.T, Schema: h.Schema, ZeroThreshold: h.ZeroThreshold, ZeroCount: h.ZeroCount,
		Count: h.Count, Sum: h.Sum, CounterResetHint: uint8(h.CounterResetHint),
		PosSpans: spans(h.PositiveSpans), PosBuckets: h.PositiveBuckets,
		NegSpans: spans(h.NegativeSpans), NegBuckets: h.NegativeBuckets,
		CustomValues: h.CustomValues, Stale: p.Stale,
	}
}

// PromHistQueries are the native-histogram differential queries.
var PromHistQueries = []string{
	"demo_nh_seconds",
	"sum(demo_nh_seconds)",
	"sum by (instance) (demo_nh_seconds)",
	"count(demo_nh_seconds)",
	"avg(demo_nh_seconds)",
	"rate(demo_nh_seconds[5m])",
	"increase(demo_nh_seconds[5m])",
	"irate(demo_nh_seconds[1m])",
	"delta(demo_nh_seconds[5m])",
	"idelta(demo_nh_seconds[1m])",
	"resets(demo_nh_seconds[30m])",
	"histogram_quantile(0.9, rate(demo_nh_seconds[5m]))",
	"histogram_quantile(0.5, sum by (instance) (rate(demo_nh_seconds[5m])))",
	"histogram_count(rate(demo_nh_seconds[5m]))",
	"histogram_sum(rate(demo_nh_seconds[5m]))",
	"histogram_avg(rate(demo_nh_seconds[5m]))",
	"histogram_stddev(rate(demo_nh_seconds[5m]))",
	"histogram_stdvar(rate(demo_nh_seconds[5m]))",
	"histogram_fraction(0, 2, rate(demo_nh_seconds[5m]))",
	"sum_over_time(demo_nh_seconds[10m])",
	"count_over_time(demo_nh_seconds[10m])",
	"last_over_time(demo_nh_seconds[10m])",
	"absent_over_time(demo_nh_seconds[10m])",
	"rate(demo_nh_custom_seconds[5m])",
	"histogram_quantile(0.9, rate(demo_nh_custom_seconds[5m]))",
	"demo_nh_mixed",
	"rate(demo_nh_mixed[5m])",
	"demo_nh_seconds * 2",
	"rate(demo_nh_seconds[5m]) / 2",
	"demo_nh_seconds > 0",
}
