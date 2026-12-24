package ingest

// Span metrics: calls and durations counted from the spans this node stores,
// written as Prometheus counters through the normal metrics path. Names,
// labels and buckets follow the OpenTelemetry span metrics connector, so
// dashboards made for it work.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

const (
	spanCallsMetric    = "traces_span_metrics_calls_total"
	spanDurationMetric = "traces_span_metrics_duration_milliseconds"

	// spanMetricsIdle is how long a series without new spans is still
	// written. If its spans come back it restarts from zero, which rate()
	// handles as a counter reset.
	spanMetricsIdle = time.Hour
)

// spanBuckets are the connector's default bucket bounds, in milliseconds.
var spanBuckets = [...]float64{2, 4, 6, 8, 10, 50, 100, 200, 400, 800, 1000, 1400, 2000, 5000, 10000, 15000}

// SpanMetricsOptions configures SpanMetrics.
type SpanMetricsOptions struct {
	Instance string        // the instance label: nodes must not share a counter
	Interval time.Duration // between two writes
	Limit    int           // label combinations per tenant
	Log      *slog.Logger
}

// SpanMetrics counts stored spans per service, name, kind and status.
type SpanMetrics struct {
	opt SpanMetricsOptions
	w   *MetricsWriter

	// writeMu keeps the periodic and the final write apart.
	writeMu sync.Mutex

	mu      sync.Mutex
	series  map[spanSeriesKey]*spanSeries
	perT    map[string]int
	written int64 // time of the last write, ms

	overflow, failures atomic.Int64
}

// spanSeriesKey is one label combination; overflow collects the spans of a
// tenant past the limit.
type spanSeriesKey struct {
	tenant, service, name, kind, status string
	overflow                            bool
}

type spanSeries struct {
	calls   uint64
	sum     float64 // ms
	buckets [len(spanBuckets) + 1]uint64
	since   int64 // ms: the counter was zero then
	started bool  // the zero has been written
	last    time.Time
}

// NewSpanMetrics counts into w once its Count is called.
func NewSpanMetrics(w *MetricsWriter, opt SpanMetricsOptions) *SpanMetrics {
	return &SpanMetrics{
		opt: opt, w: w, series: map[spanSeriesKey]*spanSeries{}, perT: map[string]int{},
		written: time.Now().UnixMilli(),
	}
}

// Positions in a spans row. They come before the first map column, where a
// row and the lake table differ.
var (
	spanTenantCol   = spanColumn("tenant_id")
	spanServiceCol  = spanColumn("service_name")
	spanNameCol     = spanColumn("name")
	spanKindCol     = spanColumn("kind")
	spanDurationCol = spanColumn("duration_ns")
	spanStatusCol   = spanColumn("status_code")
)

func spanColumn(name string) int {
	return slices.IndexFunc(store.Spans.Columns, func(c store.Column) bool { return c.Name == name })
}

// Count adds the spans of a batch the store has accepted.
func (m *SpanMetrics) Count(b *store.Batch) {
	if m == nil {
		return
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range b.Rows[store.Spans] {
		str := func(col int) string { s, _ := row[col].(string); return s }
		ns, _ := row[spanDurationCol].(int64)
		m.get(spanSeriesKey{
			tenant: str(spanTenantCol), service: str(spanServiceCol), name: str(spanNameCol),
			kind: str(spanKindCol), status: str(spanStatusCol),
		}).add(float64(ns)/1e6, now)
	}
}

// get returns k's series, or the tenant's overflow series past the limit.
func (m *SpanMetrics) get(k spanSeriesKey) *spanSeries {
	if s := m.series[k]; s != nil {
		return s
	}
	if m.perT[k.tenant] >= m.opt.Limit {
		m.overflow.Add(1)
		k = spanSeriesKey{tenant: k.tenant, overflow: true}
		if s := m.series[k]; s != nil {
			return s
		}
	} else {
		m.perT[k.tenant]++
		// The strings point into the request's memory.
		k.service, k.name = strings.Clone(k.service), strings.Clone(k.name)
	}
	s := &spanSeries{since: m.written}
	m.series[k] = s
	return s
}

func (s *spanSeries) add(ms float64, now time.Time) {
	i := 0
	for i < len(spanBuckets) && ms > spanBuckets[i] {
		i++
	}
	s.buckets[i]++
	s.calls++
	s.sum += ms
	s.last = now
}

// Run writes the counters every interval until ctx ends. The caller then
// calls Write once more, when no request can add spans.
func (m *SpanMetrics) Run(ctx context.Context) {
	t := time.NewTicker(m.opt.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.Write(time.Now())
		}
	}
}

// Write stores the current value of every counter. A failed write loses
// nothing: the counters are cumulative, so the next one catches up.
func (m *SpanMetrics) Write(now time.Time) {
	if m == nil {
		return
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	byTenant, fresh := m.collect(now)
	for tenant, series := range byTenant {
		res, err := m.w.Write(tenant, series, spanMetadata)
		if err == nil && res.Rejected > 0 {
			err = errors.New(res.Reason)
		}
		if err != nil {
			m.failures.Add(1)
			m.opt.Log.Warn("span metrics not written", "tenant", tenant, "err", err)
			continue
		}
		m.mu.Lock()
		for _, s := range fresh[tenant] {
			s.started = true
		}
		m.mu.Unlock()
	}
}

var spanMetadata = []Metadata{
	{Metric: spanCallsMetric, Type: "counter", Help: "Spans stored, by service, span name, kind and status."},
	{Metric: spanDurationMetric, Type: "histogram", Unit: "milliseconds", Help: "Duration of the stored spans."},
}

// collect renders every counter at time now and drops the idle ones. fresh
// are the counters whose zero is part of this write: without it, rate()
// would miss the spans counted before a counter's first sample.
func (m *SpanMetrics) collect(now time.Time) (byTenant map[string][]Series, fresh map[string][]*spanSeries) {
	byTenant, fresh = map[string][]Series{}, map[string][]*spanSeries{}
	at := now.UnixMilli()
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, s := range m.series {
		if now.Sub(s.last) > spanMetricsIdle {
			delete(m.series, k)
			if !k.overflow {
				m.perT[k.tenant]--
			}
			continue
		}
		zero := !s.started && s.since < at
		if zero {
			fresh[k.tenant] = append(fresh[k.tenant], s)
		}
		emit := func(name, le string, v float64) {
			samples := []Sample{{T: at, V: v}}
			if zero {
				samples = []Sample{{T: s.since}, {T: at, V: v}}
			}
			byTenant[k.tenant] = append(byTenant[k.tenant], Series{Labels: k.labels(name, m.opt.Instance, le), Samples: samples})
		}
		emit(spanCallsMetric, "", float64(s.calls))
		emit(spanDurationMetric+"_count", "", float64(s.calls))
		emit(spanDurationMetric+"_sum", "", s.sum)
		var n uint64
		for i, c := range s.buckets {
			n += c
			le := "+Inf"
			if i < len(spanBuckets) {
				le = strconv.FormatFloat(spanBuckets[i], 'f', -1, 64)
			}
			emit(spanDurationMetric+"_bucket", le, float64(n))
		}
	}
	m.written = at
	return byTenant, fresh
}

func (k spanSeriesKey) labels(name, instance, le string) model.Labels {
	ls := model.Labels{{Name: model.MetricName, Value: name}, {Name: "instance", Value: instance}}
	if le != "" {
		ls = append(ls, model.Label{Name: "le", Value: le})
	}
	if k.overflow {
		return append(ls, model.Label{Name: "otel_metric_overflow", Value: "true"})
	}
	return append(ls,
		model.Label{Name: "service_name", Value: k.service},
		model.Label{Name: "span_kind", Value: "SPAN_KIND_" + strings.ToUpper(k.kind)},
		model.Label{Name: "span_name", Value: k.name},
		model.Label{Name: "status_code", Value: "STATUS_CODE_" + strings.ToUpper(k.status)})
}

// SpanMetricsStats are the self metrics of SpanMetrics.
type SpanMetricsStats struct{ Combinations, Overflow, Failures int64 }

// Statistics reports the current label combinations, the spans counted
// under an overflow series and the failed writes.
func (m *SpanMetrics) Statistics() SpanMetricsStats {
	m.mu.Lock()
	n := len(m.series)
	m.mu.Unlock()
	return SpanMetricsStats{int64(n), m.overflow.Load(), m.failures.Load()}
}

// String describes the settings for the start-up log.
func (o SpanMetricsOptions) String() string {
	return fmt.Sprintf("every %s, at most %d label combinations per tenant, instance %q", o.Interval, o.Limit, o.Instance)
}
