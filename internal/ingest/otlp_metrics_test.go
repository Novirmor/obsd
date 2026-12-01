package ingest

import (
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/novirmor/obsd/internal/config"
)

func TestOTLPMetricsConvert(t *testing.T) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "api")
	rm.Resource().Attributes().PutStr("service.namespace", "shop")
	rm.Resource().Attributes().PutStr("service.instance.id", "i-1")
	rm.Resource().Attributes().PutStr("k8s.pod.name", "api-0")
	ms := rm.ScopeMetrics().AppendEmpty().Metrics()
	ts := pcommon.NewTimestampFromTime(time.UnixMilli(1700000000000))

	c := ms.AppendEmpty()
	c.SetName("http.server.requests")
	c.SetUnit("1")
	s := c.SetEmptySum()
	s.SetIsMonotonic(true)
	s.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	dp := s.DataPoints().AppendEmpty()
	dp.SetTimestamp(ts)
	dp.SetIntValue(7)
	dp.Attributes().PutStr("http.method", "GET")

	h := ms.AppendEmpty()
	h.SetName("rpc.duration")
	h.SetUnit("ms")
	hist := h.SetEmptyHistogram()
	hist.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	hdp := hist.DataPoints().AppendEmpty()
	hdp.SetTimestamp(ts)
	hdp.ExplicitBounds().FromRaw([]float64{10, 100})
	hdp.BucketCounts().FromRaw([]uint64{1, 2, 3})
	hdp.SetCount(6)
	hdp.SetSum(500)

	d := ms.AppendEmpty()
	d.SetName("delta.sum")
	ds := d.SetEmptySum()
	ds.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	ds.DataPoints().AppendEmpty().SetIntValue(1)

	conv := NewOTLPMetricsConverter(config.OTLPConfig{MaxExpHistogramBuckets: 160})
	series, meta, st := conv.Convert(md)
	if st.Dropped != 1 {
		t.Fatalf("delta should be dropped: %+v", st)
	}
	got := map[string]float64{}
	for _, s := range series {
		got[s.Labels.Normalize().String()] = s.Samples[0].V
	}
	want := map[string]float64{
		`{__name__="http_server_requests_total", http_method="GET", instance="i-1", job="shop/api"}`: 7,
		`{__name__="rpc_duration_milliseconds_bucket", instance="i-1", job="shop/api", le="10"}`:     1,
		`{__name__="rpc_duration_milliseconds_bucket", instance="i-1", job="shop/api", le="100"}`:    3,
		`{__name__="rpc_duration_milliseconds_bucket", instance="i-1", job="shop/api", le="+Inf"}`:   6,
		`{__name__="rpc_duration_milliseconds_sum", instance="i-1", job="shop/api"}`:                 500,
		`{__name__="rpc_duration_milliseconds_count", instance="i-1", job="shop/api"}`:               6,
		`{__name__="target_info", instance="i-1", job="shop/api", k8s_pod_name="api-0"}`:             1,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("missing/wrong %s: got %v want %v\nall: %v", k, got[k], v, got)
		}
	}
	if len(meta) < 2 || meta[0].Type != "counter" {
		t.Fatalf("meta: %+v", meta)
	}
}

func TestExpToClassic(t *testing.T) {
	dp := pmetric.NewExponentialHistogramDataPoint()
	dp.SetScale(0) // base 2: bucket i covers (2^i, 2^(i+1)]
	dp.SetZeroCount(1)
	dp.Positive().SetOffset(0)
	dp.Positive().BucketCounts().FromRaw([]uint64{1, 2, 3}) // (1,2], (2,4], (4,8]
	dp.Negative().BucketCounts().FromRaw([]uint64{4})
	dp.SetCount(11)
	got := ExpToClassic(dp, 160)
	want := []ClassicBucket{{"0", 5}, {"2", 6}, {"4", 8}, {"8", 11}, {"+Inf", 11}}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("bucket %d: got %v want %v", i, got[i], want[i])
		}
	}
	// Downscaling keeps totals.
	dp2 := pmetric.NewExponentialHistogramDataPoint()
	dp2.SetScale(3)
	raw := make([]uint64, 400)
	for i := range raw {
		raw[i] = 1
	}
	dp2.Positive().BucketCounts().FromRaw(raw)
	dp2.SetCount(400)
	b := ExpToClassic(dp2, 100)
	if len(b) > 102 || b[len(b)-2].Count != 400 {
		t.Fatalf("downscale: %d buckets, last %v", len(b), b[len(b)-2])
	}
}
