package ingest

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote/otlptranslator/prometheusremotewrite"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/novirmor/obsd/internal/config"
)

// upstreamAppender captures what Prometheus' own OTLP receiver appends.
type upstreamAppender struct {
	hist map[string]*histogram.Histogram
}

func (a *upstreamAppender) Append(_ storage.SeriesRef, ls labels.Labels, _, _ int64, _ float64, h *histogram.Histogram, _ *histogram.FloatHistogram, _ storage.AppendV2Options) (storage.SeriesRef, error) {
	if h != nil {
		a.hist[ls.String()] = h
	}
	return 0, nil
}
func (*upstreamAppender) Commit() error   { return nil }
func (*upstreamAppender) Rollback() error { return nil }

type expCase struct {
	name                 string
	scale                int32
	posOffset, negOffset int32
	pos, neg             []uint64
	zero, count          uint64
	sum                  float64 // NaN: no sum
	stale                bool
}

func expMetrics(cases []expCase) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "api")
	rm.Resource().Attributes().PutStr("service.instance.id", "i-1")
	ms := rm.ScopeMetrics().AppendEmpty().Metrics()
	m := ms.AppendEmpty()
	m.SetName("rpc.duration")
	m.SetUnit("s")
	eh := m.SetEmptyExponentialHistogram()
	eh.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	for _, c := range cases {
		dp := eh.DataPoints().AppendEmpty()
		dp.Attributes().PutStr("case", c.name)
		dp.SetTimestamp(pcommon.Timestamp(1_700_000_000_000_000_000))
		dp.SetScale(c.scale)
		dp.SetZeroCount(c.zero)
		dp.SetCount(c.count)
		if !math.IsNaN(c.sum) {
			dp.SetSum(c.sum)
		}
		dp.Positive().SetOffset(c.posOffset)
		dp.Positive().BucketCounts().FromRaw(c.pos)
		dp.Negative().SetOffset(c.negOffset)
		dp.Negative().BucketCounts().FromRaw(c.neg)
		if c.stale {
			dp.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
		}
	}
	return md
}

// With OBSD_OTLP_EXP_HISTOGRAMS=native, an exponential histogram must be
// stored exactly as Prometheus' OTLP receiver stores it: same series name
// and labels, schema, zero bucket, count, sum and buckets.
func TestExpToNativeMatchesPrometheus(t *testing.T) {
	cases := []expCase{
		{name: "base2", scale: 0, pos: []uint64{1, 2, 3}, neg: []uint64{4}, zero: 1, count: 11, sum: 20},
		{name: "fine", scale: 3, posOffset: -5, pos: []uint64{1, 0, 0, 2, 5}, count: 8, sum: 1.5},
		{name: "downscaled", scale: 11, posOffset: 37, pos: []uint64{1, 1, 1, 1, 1, 1, 1, 1, 1}, negOffset: -3, neg: []uint64{2, 0, 3}, count: 14, sum: -2},
		{name: "gaps", scale: 1, posOffset: 2, pos: []uint64{3, 0, 0, 0, 0, 4, 0, 0, 1}, count: 8, sum: 9},
		{name: "nosum", scale: -2, pos: []uint64{5}, count: 5, sum: math.NaN()},
		{name: "empty", scale: 4, count: 0, sum: 0},
		{name: "zeroonly", scale: 2, zero: 7, count: 7, sum: 0},
		{name: "stale", scale: 0, pos: []uint64{1}, count: 1, sum: 1, stale: true},
	}
	md := expMetrics(cases)

	up := &upstreamAppender{hist: map[string]*histogram.Histogram{}}
	conv := prometheusremotewrite.NewPrometheusConverter(up)
	if _, err := conv.FromMetrics(context.Background(), md, prometheusremotewrite.Settings{AddMetricSuffixes: true, DisableTargetInfo: true}); err != nil {
		t.Fatal(err)
	}

	ours := NewOTLPMetricsConverter(config.OTLPConfig{MaxExpHistogramBuckets: 160})
	ours.NativeExpHistograms = true
	series, meta, st := ours.Convert(md)
	if st.Dropped != 0 || st.Points != len(cases) {
		t.Fatalf("stats = %+v, want %d points", st, len(cases))
	}
	if len(meta) == 0 || meta[0].Type != "histogram" || meta[0].Metric != "rpc_duration_seconds" {
		t.Fatalf("metadata = %+v", meta)
	}
	got := 0
	for _, s := range series {
		if len(s.Histograms) == 0 {
			continue // target_info
		}
		got++
		key := s.Labels.Normalize().String()
		want, ok := up.hist[key]
		if !ok {
			t.Errorf("series %s: Prometheus has no such series; it has %v", key, mapsKeys(up.hist))
			continue
		}
		wf, h := want.ToFloat(nil), s.Histograms[0]
		if len(s.Samples) != 0 || len(s.Histograms) != 1 {
			t.Errorf("%s: %d floats, %d histograms", key, len(s.Samples), len(s.Histograms))
		}
		if h.T != 1_700_000_000_000 {
			t.Errorf("%s: t = %d", key, h.T)
		}
		if value.IsStaleNaN(wf.Sum) {
			if !h.Stale || !value.IsStaleNaN(h.Sum) {
				t.Errorf("%s: want a stale marker, got %+v", key, h)
			}
			continue
		}
		// The zero threshold follows the Prometheus 3.7 fixtures, not the linked
		// library (see otlpZeroThreshold).
		if h.Stale || h.Schema != wf.Schema || h.ZeroThreshold != otlpZeroThreshold || h.ZeroCount != wf.ZeroCount ||
			h.Count != wf.Count || h.Sum != wf.Sum || h.CounterResetHint != uint8(wf.CounterResetHint) ||
			!slices.Equal(h.PosSpans, spansOf(wf.PositiveSpans)) || !slices.Equal(h.PosBuckets, wf.PositiveBuckets) ||
			!slices.Equal(h.NegSpans, spansOf(wf.NegativeSpans)) || !slices.Equal(h.NegBuckets, wf.NegativeBuckets) {
			t.Errorf("%s:\n got  %+v\n want %+v", key, h, wf)
		}
	}
	if got != len(up.hist) || got != len(cases) {
		t.Fatalf("%d native series, Prometheus %d, cases %d", got, len(up.hist), len(cases))
	}
}

// A scale Prometheus cannot represent is dropped, not stored.
func TestExpToNativeRejectsLowScale(t *testing.T) {
	md := expMetrics([]expCase{
		{name: "ok", scale: 0, pos: []uint64{1}, count: 1, sum: 1},
		{name: "low", scale: histogram.ExponentialSchemaMin - 1, pos: []uint64{1}, count: 1, sum: 1},
	})
	conv := NewOTLPMetricsConverter(config.OTLPConfig{})
	conv.NativeExpHistograms = true
	series, _, st := conv.Convert(md)
	if st.Dropped != 1 || st.Points != 1 {
		t.Fatalf("stats = %+v", st)
	}
	for _, s := range series {
		if len(s.Histograms) > 0 && s.Labels.Get("case") != "ok" {
			t.Fatalf("stored %v", s.Labels)
		}
	}
}

// The default stays classic: dashboards query _bucket, _sum and _count.
func TestExpHistogramsDefaultClassic(t *testing.T) {
	t.Setenv(ExpHistogramsEnv, "")
	md := expMetrics([]expCase{{name: "a", scale: 0, pos: []uint64{1}, count: 1, sum: 1}})
	series, _, _ := NewOTLPMetricsConverter(config.OTLPConfig{}).Convert(md)
	for _, s := range series {
		if len(s.Histograms) > 0 {
			t.Fatalf("native histogram by default: %v", s.Labels)
		}
	}
	for v, want := range map[string]bool{"": false, "classic": false, "native": true} {
		t.Setenv(ExpHistogramsEnv, v)
		if got, err := NativeExpHistogramsFromEnv(); err != nil || got != want {
			t.Errorf("%q: got %v, %v", v, got, err)
		}
		if got := NewOTLPMetricsConverter(config.OTLPConfig{}).NativeExpHistograms; got != want {
			t.Errorf("%q: converter native = %v", v, got)
		}
	}
	t.Setenv(ExpHistogramsEnv, "Native")
	if _, err := NativeExpHistogramsFromEnv(); err == nil {
		t.Error("want an error for an unknown value")
	}
}

func mapsKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
