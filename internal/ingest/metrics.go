// Package ingest converts incoming telemetry into hot-buffer rows.
package ingest

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/novirmor/obsd/internal/limits"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

type Sample struct {
	T     int64 // unix ms
	V     float64
	Stale bool
}

// HistogramSample is one native histogram in float-histogram form, with
// absolute bucket counts (integers are converted on ingest).
type HistogramSample struct {
	T                int64 // unix ms
	Schema           int32
	ZeroThreshold    float64
	ZeroCount        float64
	Count            float64
	Sum              float64
	CounterResetHint uint8
	PosSpans         []store.HistogramSpan
	PosBuckets       []float64
	NegSpans         []store.HistogramSpan
	NegBuckets       []float64
	CustomValues     []float64
	Stale            bool
}

// Series carries one label set (including __name__), its float samples and
// its native histograms.
type Series struct {
	Labels     model.Labels
	Samples    []Sample
	Histograms []HistogramSample

	// Set for a series the remote-write decoder found in its cache; Labels is
	// then nil and decodeKnownLabels returns them.
	known     cachedSeries
	rawLabels []byte
}

type Metadata struct {
	Metric, Type, Unit, Help string
}

// Result summarizes one write.
type Result struct {
	Samples    int
	Histograms int
	Rejected   int
	Reason     string
}

var ErrSeriesLimit = errors.New("per-tenant active series limit reached")

// Stats are process-wide ingest counters.
type Stats struct {
	Samples, Series, LogLines, Spans, Rejected, Requests atomic.Int64
}

// MetricsWriter writes samples and the series/metadata rows they need.
type MetricsWriter struct {
	st       *store.Store
	lim      *limits.Limiter
	cacheMax int
	Stats    *Stats

	mu    sync.Mutex
	known map[seriesKey]struct{}
	perT  map[string]int
	meta  map[string]struct{}
}

type seriesKey struct {
	tenant string
	day    int64
	id     uint64
}

// seriesCacheEntries applies the default of ingest.series_cache_entries.
func seriesCacheEntries(n int) int {
	if n <= 0 {
		return 100000
	}
	return n
}

func NewMetricsWriter(st *store.Store, lim *limits.Limiter, cacheEntries int, stats *Stats) *MetricsWriter {
	return &MetricsWriter{
		st: st, lim: lim, cacheMax: seriesCacheEntries(cacheEntries), Stats: stats,
		known: map[seriesKey]struct{}{}, perT: map[string]int{}, meta: map[string]struct{}{},
	}
}

func dayOf(ms int64) int64 { return ms / 86400000 }

func (w *MetricsWriter) collectUnseenDays(tenant string, id uint64, s *Series) ([4]int64, int, map[int64]bool) {
	// A series usually touches one or two days per request; the map is
	// only allocated for the rare wide backfill.
	var days [4]int64
	nd := 0
	var extra map[int64]bool
	addDay := func(d int64) {
		for _, x := range days[:nd] {
			if x == d {
				return
			}
		}
		if nd < len(days) {
			days[nd] = d
			nd++
			return
		}
		if extra == nil {
			extra = map[int64]bool{}
		}
		extra[d] = true
	}
	for _, smp := range s.Samples {
		k := seriesKey{tenant, dayOf(smp.T), id}
		if _, ok := w.known[k]; !ok {
			addDay(k.day)
		}
	}
	for _, h := range s.Histograms {
		k := seriesKey{tenant, dayOf(h.T), id}
		if _, ok := w.known[k]; !ok {
			addDay(k.day)
		}
	}
	return days, nd, extra
}

func (w *MetricsWriter) recordSeriesDays(b *store.Batch, added *[]seriesKey, tenant, name string, id uint64, ls model.Labels, days [4]int64, nd int, extra map[int64]bool) {
	newDay := func(d int64) {
		k := seriesKey{tenant, d, id}
		w.known[k] = struct{}{}
		*added = append(*added, k)
		w.perT[tenant]++
		b.Add(store.MetricsSeries, store.SeriesRow(tenant, time.UnixMilli(d*86400000).UTC(), id, name, ls))
		b.Bytes += int64(ls.Size())
		w.Stats.Series.Add(1)
	}
	for j := 0; j < nd; j++ {
		newDay(days[j])
	}
	for d := range extra {
		newDay(d)
	}
}

func appendSeriesPoints(b *store.Batch, tenant string, id uint64, s *Series) {
	for _, smp := range s.Samples {
		b.Samples = append(b.Samples, store.MetricPoint{SeriesID: id, T: smp.T, V: smp.V, Stale: smp.Stale})
	}
	for _, h := range s.Histograms {
		b.Add(store.MetricsHistograms, store.HistogramRow(tenant, store.HistogramPoint{
			SeriesID: id, T: h.T, Schema: h.Schema, ZeroThreshold: h.ZeroThreshold,
			ZeroCount: h.ZeroCount, Count: h.Count, Sum: h.Sum, CounterResetHint: h.CounterResetHint,
			PosSpans: h.PosSpans, PosBuckets: h.PosBuckets, NegSpans: h.NegSpans, NegBuckets: h.NegBuckets,
			CustomValues: h.CustomValues, Stale: h.Stale,
		}))
		b.Bytes += 128 + int64(8*(len(h.PosSpans)+len(h.NegSpans))) +
			int64(8*(len(h.PosBuckets)+len(h.NegBuckets)+len(h.CustomValues)))
	}
	b.Bytes += int64(len(s.Samples)) * 40
}

func (w *MetricsWriter) writeMetadata(b *store.Batch, tenant string, meta []Metadata) (added []string) {
	today := store.Day(time.Now())
	for _, m := range meta {
		if m.Metric == "" {
			continue
		}
		k := fmt.Sprintf("%s|%s|%s|%s|%s|%d", tenant, m.Metric, m.Type, m.Unit, m.Help, today.Unix())
		if _, ok := w.meta[k]; ok {
			continue
		}
		if len(w.meta) > 100000 {
			w.meta = map[string]struct{}{}
		}
		w.meta[k] = struct{}{}
		added = append(added, k)
		b.Add(store.MetricsMetadata, store.MetadataRow(tenant, today, m.Metric, m.Type, m.Unit, m.Help))
	}
	return added
}

// forget undoes the series-days and metadata a failed request recorded as
// known, so a client retry writes their metrics_series rows again. Without it the
// retried samples would land without a series row for that day.
func (w *MetricsWriter) forget(added []seriesKey, addedMeta []string) {
	if len(added) == 0 && len(addedMeta) == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, k := range added {
		if _, ok := w.known[k]; ok {
			delete(w.known, k)
			w.perT[k.tenant]--
		}
	}
	for _, k := range addedMeta {
		delete(w.meta, k)
	}
}

const (
	maxPooledMetricPoints = 32768
	maxPooledPrepSeries   = 4096
)

type preparedSeries struct {
	name string
	id   uint64
	ls   model.Labels
	n    int
}

var (
	metricPointPool = sync.Pool{
		New: func() any {
			s := make([]store.MetricPoint, 0, 512)
			return &s
		},
	}
	preparedSeriesPool = sync.Pool{
		New: func() any {
			s := make([]preparedSeries, 0, 512)
			return &s
		},
	}
)

func getMetricPoints(n int) *[]store.MetricPoint {
	sp := metricPointPool.Get().(*[]store.MetricPoint)
	*sp = slices.Grow((*sp)[:0], n)
	return sp
}

func putMetricPoints(sp *[]store.MetricPoint) {
	if cap(*sp) <= maxPooledMetricPoints {
		*sp = (*sp)[:0]
		metricPointPool.Put(sp)
	}
}

func getPreparedSeries(n int) *[]preparedSeries {
	sp := preparedSeriesPool.Get().(*[]preparedSeries)
	*sp = slices.Grow((*sp)[:0], n)
	return sp
}

func putPreparedSeries(sp *[]preparedSeries) {
	if cap(*sp) <= maxPooledPrepSeries {
		clear(*sp)
		*sp = (*sp)[:0]
		preparedSeriesPool.Put(sp)
	}
}

// Write validates and appends series for a tenant.
func (w *MetricsWriter) Write(tenant string, series []Series, meta []Metadata) (Result, error) {
	total := 0
	prepPtr := getPreparedSeries(len(series))
	defer putPreparedSeries(prepPtr)
	prep := *prepPtr

	var res Result
	for i := range series {
		s := &series[i]
		total += len(s.Samples)
		id, name, ls := s.identity()
		prep = append(prep, preparedSeries{name: name, id: id, ls: ls, n: len(s.Samples) + len(s.Histograms)})
	}
	*prepPtr = prep

	ptsPtr := getMetricPoints(total)
	defer putMetricPoints(ptsPtr)
	b := store.Batch{SampleTenant: tenant, Samples: *ptsPtr}
	var added []seriesKey // series-days first written by this request
	maxSeries := 0
	if w.lim != nil {
		maxSeries = w.lim.MaxActiveSeries()
	}
	w.mu.Lock()
	if len(w.known) > w.cacheMax {
		// Bounded cache: forgetting only means series rows get written again,
		// which queries de-duplicate.
		w.known = map[seriesKey]struct{}{}
		w.perT = map[string]int{}
	}
	for i := range series {
		s := &series[i]
		ps := &prep[i]
		if ps.name == "" || ps.n == 0 {
			res.Rejected += ps.n
			continue
		}
		days, nd, extra := w.collectUnseenDays(tenant, ps.id, s)
		if nd+len(extra) > 0 && maxSeries > 0 && w.perT[tenant]+nd+len(extra) > maxSeries {
			res.Rejected += ps.n
			res.Reason = ErrSeriesLimit.Error()
			continue
		}
		if len(s.Histograms) > 0 {
			// Before the rows are visible: a query must route to the
			// Prometheus engine as soon as it can see a histogram sample.
			w.st.NoteHistogramMetric(tenant, ps.name)
		}
		if nd > 0 && ps.ls == nil {
			ps.ls = s.decodeKnownLabels()
		}
		w.recordSeriesDays(&b, &added, tenant, ps.name, ps.id, ps.ls, days, nd, extra)
		appendSeriesPoints(&b, tenant, ps.id, s)
		res.Samples += len(s.Samples)
		res.Histograms += len(s.Histograms)
	}
	addedMeta := w.writeMetadata(&b, tenant, meta)
	w.mu.Unlock()
	*ptsPtr = b.Samples
	if b.Len() > 0 {
		if err := w.st.Append(store.SignalMetrics, &b); err != nil {
			w.forget(added, addedMeta)
			return res, err
		}
	}
	w.Stats.Samples.Add(int64(res.Samples + res.Histograms))
	w.Stats.Rejected.Add(int64(res.Rejected))
	if res.Rejected > 0 && res.Reason == ErrSeriesLimit.Error() && res.Samples == 0 {
		return res, ErrSeriesLimit
	}
	return res, nil
}
