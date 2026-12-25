package ingest

import (
	"math"
	"strconv"

	"github.com/prometheus/otlptranslator"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/model"
)

// OTLPMetricsConverter maps OTLP metrics to Prometheus series following the
// OpenTelemetry → Prometheus compatibility rules (otlptranslator).
type OTLPMetricsConverter struct {
	namer      otlptranslator.MetricNamer
	labelNamer otlptranslator.LabelNamer
	unitNamer  otlptranslator.UnitNamer
	promote    []string
	maxBuckets int
	// NativeExpHistograms stores exponential histograms as native
	// histograms, as Prometheus does, instead of classic _bucket, _sum and
	// _count series (OBSD_OTLP_EXP_HISTOGRAMS).
	NativeExpHistograms bool
}

// ExpHistogramsEnv selects how OTLP exponential histograms are stored.
const ExpHistogramsEnv = "OBSD_OTLP_EXP_HISTOGRAMS"

// NativeExpHistogramsFromEnv reads ExpHistogramsEnv: "classic" (the
// default) or "native".
func NativeExpHistogramsFromEnv() (bool, error) {
	v, err := envvar.Enum(ExpHistogramsEnv, "classic", "classic", "native")
	return v == "native", err
}

func NewOTLPMetricsConverter(c config.OTLPConfig) *OTLPMetricsConverter {
	strategy := otlptranslator.TranslationStrategyOption(c.TranslationStrategy)
	if strategy == "" {
		strategy = otlptranslator.UnderscoreEscapingWithSuffixes
	}
	return &OTLPMetricsConverter{
		namer:      otlptranslator.NewMetricNamer("", strategy),
		labelNamer: otlptranslator.LabelNamer{UTF8Allowed: !strategy.ShouldEscape()},
		unitNamer:  otlptranslator.UnitNamer{UTF8Allowed: !strategy.ShouldEscape()},
		promote:    c.PromoteResourceAttr,
		maxBuckets: c.MaxExpHistogramBuckets,
		// The server validates the variable at start-up.
		NativeExpHistograms: func() bool { v, _ := NativeExpHistogramsFromEnv(); return v }(),
	}
}

// ConvertStats counts points the converter could not represent.
type ConvertStats struct {
	Points  int
	Dropped int
}

const staleFlag = pmetric.DataPointFlags(1) // FLAG_NO_RECORDED_VALUE

func (c *OTLPMetricsConverter) Convert(md pmetric.Metrics) ([]Series, []Metadata, ConvertStats) {
	var out []Series
	var meta []Metadata
	var st ConvertStats
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		res := rm.Resource().Attributes()
		base := c.resourceLabels(res)
		var latest int64
		sms := rm.ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				m := ms.At(k)
				ss, md, t, s := c.convertMetric(m, base)
				out = append(out, ss...)
				if md.Metric != "" {
					meta = append(meta, md)
				}
				st.Points += s.Points
				st.Dropped += s.Dropped
				if t > latest {
					latest = t
				}
			}
		}
		if ti := c.targetInfo(res, base); ti != nil && latest > 0 {
			out = append(out, Series{Labels: ti, Samples: []Sample{{T: latest, V: 1}}})
			meta = append(meta, Metadata{Metric: "target_info", Type: "gauge", Help: "Target metadata"})
		}
	}
	return out, meta, st
}

// resourceLabels returns job/instance plus promoted resource attributes.
func (c *OTLPMetricsConverter) resourceLabels(res pcommon.Map) model.Labels {
	var ls model.Labels
	if svc, ok := res.Get("service.name"); ok && svc.AsString() != "" {
		job := svc.AsString()
		if ns, ok := res.Get("service.namespace"); ok && ns.AsString() != "" {
			job = ns.AsString() + "/" + job
		}
		ls = append(ls, model.Label{Name: "job", Value: job})
	}
	if inst, ok := res.Get("service.instance.id"); ok && inst.AsString() != "" {
		ls = append(ls, model.Label{Name: "instance", Value: inst.AsString()})
	}
	for _, a := range c.promote {
		if v, ok := res.Get(a); ok {
			if n, err := c.labelNamer.Build(a); err == nil {
				ls = append(ls, model.Label{Name: n, Value: v.AsString()})
			}
		}
	}
	return ls
}

func (c *OTLPMetricsConverter) targetInfo(res pcommon.Map, base model.Labels) model.Labels {
	ls := model.Labels{{Name: model.MetricName, Value: "target_info"}}
	for _, l := range base {
		if l.Name == "job" || l.Name == "instance" {
			ls = append(ls, l)
		}
	}
	extra := 0
	res.Range(func(k string, v pcommon.Value) bool {
		switch k {
		case "service.name", "service.namespace", "service.instance.id":
			return true
		}
		if n, err := c.labelNamer.Build(k); err == nil {
			ls = appendJoin(ls, n, v.AsString())
			extra++
		}
		return true
	})
	if extra == 0 {
		return nil
	}
	return ls
}

// appendJoin adds a label; on a name collision values are joined with ";"
// as the OTel→Prometheus spec requires.
func appendJoin(ls model.Labels, name, val string) model.Labels {
	for i := range ls {
		if ls[i].Name == name {
			ls[i].Value += ";" + val
			return ls
		}
	}
	return append(ls, model.Label{Name: name, Value: val})
}

func (c *OTLPMetricsConverter) pointLabels(base model.Labels, attrs pcommon.Map, name string, extra ...model.Label) model.Labels {
	ls := make(model.Labels, 0, len(base)+attrs.Len()+2)
	attrs.Range(func(k string, v pcommon.Value) bool {
		if n, err := c.labelNamer.Build(k); err == nil {
			ls = appendJoin(ls, n, v.AsString())
		}
		return true
	})
	for _, l := range base {
		// Resource-derived job/instance win over point attributes.
		found := false
		for i := range ls {
			if ls[i].Name == l.Name {
				ls[i].Value = l.Value
				found = true
			}
		}
		if !found {
			ls = append(ls, l)
		}
	}
	ls = append(ls, extra...)
	ls = append(ls, model.Label{Name: model.MetricName, Value: name})
	return ls.Normalize()
}

func nsToMs(t pcommon.Timestamp) int64 { return int64(t) / 1e6 }

func (c *OTLPMetricsConverter) name(m pmetric.Metric, typ otlptranslator.MetricType) string {
	n, err := c.namer.Build(otlptranslator.Metric{Name: m.Name(), Unit: m.Unit(), Type: typ})
	if err != nil || n == "" {
		return ""
	}
	return n
}

type metricEmitFn func(ls model.Labels, t int64, v float64, stale bool)

func (c *OTLPMetricsConverter) convertNumberDPs(base model.Labels, name string, dps pmetric.NumberDataPointSlice, emit metricEmitFn) {
	for i := 0; i < dps.Len(); i++ {
		dp := dps.At(i)
		emit(c.pointLabels(base, dp.Attributes(), name), nsToMs(dp.Timestamp()), numberValue(dp), dp.Flags()&staleFlag != 0)
	}
}

func (c *OTLPMetricsConverter) convertHistogramDPs(base model.Labels, name string, dps pmetric.HistogramDataPointSlice, emit metricEmitFn) {
	for i := 0; i < dps.Len(); i++ {
		dp := dps.At(i)
		t, stale := nsToMs(dp.Timestamp()), dp.Flags()&staleFlag != 0
		bounds, counts := dp.ExplicitBounds(), dp.BucketCounts()
		var cum uint64
		for b := 0; b < bounds.Len() && b < counts.Len(); b++ {
			cum += counts.At(b)
			emit(c.pointLabels(base, dp.Attributes(), name+"_bucket", model.Label{Name: "le", Value: formatLe(bounds.At(b))}), t, float64(cum), stale)
		}
		emit(c.pointLabels(base, dp.Attributes(), name+"_bucket", model.Label{Name: "le", Value: "+Inf"}), t, float64(dp.Count()), stale)
		if dp.HasSum() {
			emit(c.pointLabels(base, dp.Attributes(), name+"_sum"), t, dp.Sum(), stale)
		}
		emit(c.pointLabels(base, dp.Attributes(), name+"_count"), t, float64(dp.Count()), stale)
	}
}

func (c *OTLPMetricsConverter) convertExpHistogram(m pmetric.Metric, base model.Labels, emit metricEmitFn, out *[]Series, st *ConvertStats, latest *int64) (Metadata, bool) {
	h := m.ExponentialHistogram()
	if h.AggregationTemporality() == pmetric.AggregationTemporalityDelta {
		st.Dropped += h.DataPoints().Len()
		return Metadata{}, false
	}
	name := c.name(m, otlptranslator.MetricTypeHistogram)
	md := Metadata{Metric: name, Type: "histogram", Unit: c.unitNamer.Build(m.Unit()), Help: m.Description()}
	dps := h.DataPoints()
	if c.NativeExpHistograms {
		for i := 0; i < dps.Len(); i++ {
			dp := dps.At(i)
			hs, err := ExpToNative(dp)
			if err != nil {
				st.Dropped++
				continue
			}
			*out = append(*out, Series{Labels: c.pointLabels(base, dp.Attributes(), name), Histograms: []HistogramSample{hs}})
			st.Points++
			*latest = max(*latest, hs.T)
		}
		return md, true
	}
	for i := 0; i < dps.Len(); i++ {
		dp := dps.At(i)
		t, stale := nsToMs(dp.Timestamp()), dp.Flags()&staleFlag != 0
		for _, b := range ExpToClassic(dp, c.maxBuckets) {
			emit(c.pointLabels(base, dp.Attributes(), name+"_bucket", model.Label{Name: "le", Value: b.Le}), t, b.Count, stale)
		}
		if dp.HasSum() {
			emit(c.pointLabels(base, dp.Attributes(), name+"_sum"), t, dp.Sum(), stale)
		}
		emit(c.pointLabels(base, dp.Attributes(), name+"_count"), t, float64(dp.Count()), stale)
	}
	return md, true
}

func (c *OTLPMetricsConverter) convertSummaryDPs(base model.Labels, name string, dps pmetric.SummaryDataPointSlice, emit metricEmitFn) {
	for i := 0; i < dps.Len(); i++ {
		dp := dps.At(i)
		t, stale := nsToMs(dp.Timestamp()), dp.Flags()&staleFlag != 0
		qs := dp.QuantileValues()
		for q := 0; q < qs.Len(); q++ {
			emit(c.pointLabels(base, dp.Attributes(), name, model.Label{Name: "quantile", Value: formatLe(qs.At(q).Quantile())}), t, qs.At(q).Value(), stale)
		}
		emit(c.pointLabels(base, dp.Attributes(), name+"_sum"), t, dp.Sum(), stale)
		emit(c.pointLabels(base, dp.Attributes(), name+"_count"), t, float64(dp.Count()), stale)
	}
}

func (c *OTLPMetricsConverter) convertMetric(m pmetric.Metric, base model.Labels) ([]Series, Metadata, int64, ConvertStats) {
	var out []Series
	var st ConvertStats
	var latest int64
	emit := func(ls model.Labels, t int64, v float64, stale bool) {
		out = append(out, Series{Labels: ls, Samples: []Sample{{T: t, V: v, Stale: stale}}})
		st.Points++
		if t > latest {
			latest = t
		}
	}
	md := Metadata{Unit: c.unitNamer.Build(m.Unit()), Help: m.Description()}
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		name := c.name(m, otlptranslator.MetricTypeGauge)
		md.Metric, md.Type = name, "gauge"
		c.convertNumberDPs(base, name, m.Gauge().DataPoints(), emit)
	case pmetric.MetricTypeSum:
		s := m.Sum()
		if s.AggregationTemporality() == pmetric.AggregationTemporalityDelta {
			st.Dropped += s.DataPoints().Len()
			return nil, Metadata{}, 0, st
		}
		typ, ptype := otlptranslator.MetricType(otlptranslator.MetricTypeNonMonotonicCounter), "gauge"
		if s.IsMonotonic() {
			typ, ptype = otlptranslator.MetricTypeMonotonicCounter, "counter"
		}
		name := c.name(m, typ)
		md.Metric, md.Type = name, ptype
		c.convertNumberDPs(base, name, s.DataPoints(), emit)
	case pmetric.MetricTypeHistogram:
		h := m.Histogram()
		if h.AggregationTemporality() == pmetric.AggregationTemporalityDelta {
			st.Dropped += h.DataPoints().Len()
			return nil, Metadata{}, 0, st
		}
		name := c.name(m, otlptranslator.MetricTypeHistogram)
		md.Metric, md.Type = name, "histogram"
		c.convertHistogramDPs(base, name, h.DataPoints(), emit)
	case pmetric.MetricTypeExponentialHistogram:
		var ok bool
		md, ok = c.convertExpHistogram(m, base, emit, &out, &st, &latest)
		if !ok {
			return nil, Metadata{}, 0, st
		}
	case pmetric.MetricTypeSummary:
		name := c.name(m, otlptranslator.MetricTypeSummary)
		md.Metric, md.Type = name, "summary"
		c.convertSummaryDPs(base, name, m.Summary().DataPoints(), emit)
	default:
		return nil, Metadata{}, 0, st
	}
	return out, md, latest, st
}

func numberValue(dp pmetric.NumberDataPoint) float64 {
	if dp.ValueType() == pmetric.NumberDataPointValueTypeInt {
		return float64(dp.IntValue())
	}
	return dp.DoubleValue()
}

func formatLe(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

type ClassicBucket struct {
	Le    string
	Count float64
}

// ExpToClassic converts an exponential histogram data point to cumulative
// classic buckets. The scale is reduced until at most maxBuckets positive
// buckets remain. Negative buckets and the zero bucket fold into le="0" (or
// the zero threshold) since all of those observations are <= that bound.
func ExpToClassic(dp pmetric.ExponentialHistogramDataPoint, maxBuckets int) []ClassicBucket {
	if maxBuckets <= 0 {
		maxBuckets = 160
	}
	scale := dp.Scale()
	pos := dp.Positive()
	offset := int64(pos.Offset()) // the client picks it: int32 index arithmetic could wrap
	counts := make([]uint64, pos.BucketCounts().Len())
	for i := range counts {
		counts[i] = pos.BucketCounts().At(i)
	}
	// Trim trailing empty buckets.
	for len(counts) > 0 && counts[len(counts)-1] == 0 {
		counts = counts[:len(counts)-1]
	}
	for len(counts) > maxBuckets && scale > -10 {
		// Downscale by one: bucket index i maps to floor(i/2).
		newOff := floorDiv2(offset)
		last := floorDiv2(offset + int64(len(counts)) - 1)
		nc := make([]uint64, last-newOff+1)
		for i, c := range counts {
			nc[floorDiv2(offset+int64(i))-newOff] += c
		}
		counts, offset, scale = nc, newOff, scale-1
	}
	var neg uint64
	for i := 0; i < dp.Negative().BucketCounts().Len(); i++ {
		neg += dp.Negative().BucketCounts().At(i)
	}
	base := math.Pow(2, math.Pow(2, -float64(scale)))
	var out []ClassicBucket
	cum := neg + dp.ZeroCount()
	zeroLe := dp.ZeroThreshold()
	if cum > 0 || len(counts) == 0 {
		out = append(out, ClassicBucket{Le: formatLe(zeroLe), Count: float64(cum)})
	}
	for i, c := range counts {
		cum += c
		upper := math.Pow(base, float64(offset+int64(i)+1))
		if upper <= zeroLe {
			continue
		}
		out = append(out, ClassicBucket{Le: formatLe(upper), Count: float64(cum)})
	}
	out = append(out, ClassicBucket{Le: "+Inf", Count: float64(dp.Count())})
	return out
}

func floorDiv2(i int64) int64 { return i >> 1 }
