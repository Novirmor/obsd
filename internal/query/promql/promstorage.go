package promql

import (
	"context"
	"database/sql"
	"math"
	"sort"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

// A storage.Queryable over a store snapshot for queries routed to Prometheus'
// engine. It reads metrics_samples and metrics_histograms, hot and lake, and
// returns time-ordered float and histogram samples per series.

type storeQueryable struct {
	sn     *store.Snapshot
	tenant string
}

func (q storeQueryable) Querier(mint, maxt int64) (storage.Querier, error) {
	return &storeQuerier{sn: q.sn, tenant: q.tenant, mint: mint, maxt: maxt}, nil
}

type storeQuerier struct {
	sn         *store.Snapshot
	tenant     string
	mint, maxt int64
}

func (q *storeQuerier) Close() error { return nil }

func (q *storeQuerier) Select(ctx context.Context, sortSeries bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	mint, maxt := q.mint, q.maxt
	if hints != nil {
		if hints.Start != 0 {
			mint = hints.Start
		}
		if hints.End != 0 {
			maxt = hints.End
		}
	}
	ss, err := q.selectSeries(ctx, matchers, mint, maxt)
	if err != nil {
		return errSeriesSet{err}
	}
	if sortSeries {
		sort.Slice(ss, func(i, j int) bool { return ss[i].Labels().String() < ss[j].Labels().String() })
	}
	return &seriesSet{series: ss}
}

func (q *storeQuerier) LabelValues(ctx context.Context, name string, _ *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	conds := seriesConditions(q.tenant, matchers, q.mint, q.maxt)
	rel := q.sn.FromWithFilter(ctx, store.MetricsSeries, math.MinInt64, remoteFilter(q.tenant, matchers))
	expr := sqlb.Fmt("metric_name")
	if name != labels.MetricName {
		expr = sqlb.Fmt("prom_get(labels, %s)", sqlb.Str(name))
	}
	qy := sqlb.Fmt("SELECT DISTINCT %s AS v FROM %s WHERE %s AND coalesce(%s, '') <> '' ORDER BY v",
		expr, rel, sqlb.Join(conds, " AND "), expr)
	rows, err := q.sn.Store().DB.QueryContext(ctx, qy.String())
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, nil, err
		}
		out = append(out, v)
	}
	return out, nil, rows.Err()
}

func (q *storeQuerier) LabelNames(ctx context.Context, _ *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	conds := seriesConditions(q.tenant, matchers, q.mint, q.maxt)
	rel := q.sn.FromWithFilter(ctx, store.MetricsSeries, math.MinInt64, remoteFilter(q.tenant, matchers))
	qy := sqlb.Fmt("SELECT DISTINCT unnest(map_keys(labels)) AS n FROM %s WHERE %s ORDER BY n", rel, sqlb.Join(conds, " AND "))
	rows, err := q.sn.Store().DB.QueryContext(ctx, qy.String())
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, nil, err
		}
		if n != "" {
			out = append(out, n)
		}
	}
	return out, nil, rows.Err()
}

func (q *storeQuerier) selectSeries(ctx context.Context, matchers []*labels.Matcher, mint, maxt int64) ([]storage.Series, error) {
	conds := seriesConditions(q.tenant, matchers, mint, maxt)
	rel := q.sn.FromWithFilter(ctx, store.MetricsSeries, math.MinInt64, remoteFilter(q.tenant, matchers))
	qy := sqlb.Fmt("SELECT series_id, any_value(map_keys(labels)) AS ks, any_value(map_values(labels)) AS vs FROM %s WHERE %s GROUP BY series_id ORDER BY series_id",
		rel, sqlb.Join(conds, " AND "))
	rows, err := q.sn.Store().DB.QueryContext(ctx, qy.String())
	if err != nil {
		return nil, err
	}
	var ids []uint64
	labelsByID := map[uint64]model.Labels{}
	for rows.Next() {
		var id uint64
		var ks, vs []any
		if err := rows.Scan(&id, &ks, &vs); err != nil {
			rows.Close()
			return nil, err
		}
		ls := make(model.Labels, len(ks))
		for i := range ks {
			k, _ := ks[i].(string)
			v, _ := vs[i].(string)
			ls[i] = model.Label{Name: k, Value: v}
		}
		ids = append(ids, id)
		labelsByID[id] = ls
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(ids) == 0 {
		return nil, nil
	}
	points, err := q.loadPoints(ctx, ids, mint, maxt)
	if err != nil {
		return nil, err
	}
	out := make([]storage.Series, 0, len(ids))
	for _, id := range ids {
		pts := points[id]
		if len(pts) == 0 {
			continue // the series rows matched, but it has no sample in range
		}
		out = append(out, &histSeries{ls: toPromLabels(labelsByID[id]), samples: promSamples(pts)})
	}
	return out, nil
}

type samplePoint struct {
	t int64
	f float64
	h *histogram.FloatHistogram
}

func (q *storeQuerier) loadPoints(ctx context.Context, ids []uint64, mint, maxt int64) (map[uint64][]samplePoint, error) {
	out := map[uint64][]samplePoint{}
	const chunk = 500
	fromNs := timeMilliToNs(mint)
	for i := 0; i < len(ids); i += chunk {
		end := min(i+chunk, len(ids))
		part := ids[i:end]
		if err := q.loadFloats(ctx, part, mint, maxt, fromNs, out); err != nil {
			return nil, err
		}
		if err := q.loadHistograms(ctx, part, mint, maxt, fromNs, out); err != nil {
			return nil, err
		}
	}
	for id := range out {
		pts := out[id]
		sort.SliceStable(pts, func(i, j int) bool { return pts[i].t < pts[j].t })
		out[id] = pts
	}
	return out, nil
}

func (q *storeQuerier) loadFloats(ctx context.Context, ids []uint64, mint, maxt, fromNs int64, out map[uint64][]samplePoint) error {
	f := store.RemoteFilter{Tenant: q.tenant, SeriesIDs: ids}
	rel := q.sn.FromWithFilter(ctx, store.MetricsSamples, fromNs, f)
	qy := sqlb.Fmt("SELECT series_id, epoch_ms(ts), value FROM %s WHERE tenant_id = %s AND ts >= %s AND ts <= %s AND series_id IN (%s) ORDER BY series_id, ts",
		rel, sqlb.Str(q.tenant), tsLit(mint), tsLit(maxt), seriesIDList(ids))
	rows, err := q.sn.Store().DB.QueryContext(ctx, qy.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id uint64
		var t int64
		var v sql.NullFloat64
		if err := rows.Scan(&id, &t, &v); err != nil {
			return err
		}
		val := math.Float64frombits(value.StaleNaN)
		if v.Valid {
			val = v.Float64
		}
		out[id] = append(out[id], samplePoint{t: t, f: val})
	}
	return rows.Err()
}

func (q *storeQuerier) loadHistograms(ctx context.Context, ids []uint64, mint, maxt, fromNs int64, out map[uint64][]samplePoint) error {
	f := store.RemoteFilter{Tenant: q.tenant, SeriesIDs: ids}
	rel := q.sn.FromWithFilter(ctx, store.MetricsHistograms, fromNs, f)
	qy := sqlb.Fmt(`SELECT series_id, epoch_ms(ts), schema, zero_threshold, zero_count, count, sum,
		counter_reset_hint, pos_spans, pos_buckets, neg_spans, neg_buckets, custom_values, stale
		FROM %s WHERE tenant_id = %s AND ts >= %s AND ts <= %s AND series_id IN (%s) ORDER BY series_id, ts`,
		rel, sqlb.Str(q.tenant), tsLit(mint), tsLit(maxt), seriesIDList(ids))
	rows, err := q.sn.Store().DB.QueryContext(ctx, qy.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id                           uint64
			t                            int64
			schema                       int32
			zeroThreshold, zeroCount     float64
			count, sum                   float64
			hint                         uint8
			posSpans, negSpans           []any
			posBuckets, negBuckets, cust []any
			stale                        bool
		)
		if err := rows.Scan(&id, &t, &schema, &zeroThreshold, &zeroCount, &count, &sum, &hint,
			&posSpans, &posBuckets, &negSpans, &negBuckets, &cust, &stale); err != nil {
			return err
		}
		if stale {
			// A stale histogram is a float stale marker for the engine.
			out[id] = append(out[id], samplePoint{t: t, f: math.Float64frombits(value.StaleNaN)})
			continue
		}
		h := &histogram.FloatHistogram{
			Schema:           schema,
			ZeroThreshold:    zeroThreshold,
			ZeroCount:        zeroCount,
			Count:            count,
			Sum:              sum,
			CounterResetHint: histogram.CounterResetHint(hint),
			PositiveSpans:    spansOfAny(posSpans),
			PositiveBuckets:  floatsOfAny(posBuckets),
			NegativeSpans:    spansOfAny(negSpans),
			NegativeBuckets:  floatsOfAny(negBuckets),
			CustomValues:     floatsOfAny(cust),
		}
		out[id] = append(out[id], samplePoint{t: t, h: h})
	}
	return rows.Err()
}

// histSeries is one series as Prometheus' engine sees it.
type histSeries struct {
	ls      labels.Labels
	samples chunks.SampleSlice
}

func (s *histSeries) Labels() labels.Labels { return s.ls }

func (s *histSeries) Iterator(chunkenc.Iterator) chunkenc.Iterator {
	return ownedHistIterator{storage.NewListSeriesIterator(s.samples)}
}

// ownedHistIterator hands out histograms the caller owns, as the
// chunkenc.Iterator contract requires. Prometheus' list iterator returns the
// stored pointer and ignores the caller's buffer, but the engine keeps the
// returned objects in pooled point slices and later CopyTo()s into them, from
// any query. With the stored pointer, one query overwrote the samples of
// another one running at the same time (the compliance-nh flake).
type ownedHistIterator struct{ chunkenc.Iterator }

func (it ownedHistIterator) AtFloatHistogram(fh *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	t, h := it.Iterator.AtFloatHistogram(nil)
	if h == nil {
		return t, nil
	}
	if fh == nil {
		return t, h.Copy()
	}
	h.CopyTo(fh)
	return t, fh
}

// promSample adapts one stored point to chunks.Sample so Prometheus' list
// iterator (and its Seek semantics) can be reused.
type promSample struct {
	t  int64
	f  float64
	fh *histogram.FloatHistogram
}

func (s promSample) T() int64  { return s.t }
func (s promSample) ST() int64 { return 0 }
func (s promSample) F() float64 {
	if s.fh != nil {
		return s.fh.Sum
	}
	return s.f
}
func (s promSample) H() *histogram.Histogram       { return nil }
func (s promSample) FH() *histogram.FloatHistogram { return s.fh }
func (s promSample) Copy() chunks.Sample           { return s }
func (s promSample) Type() chunkenc.ValueType {
	if s.fh != nil {
		return chunkenc.ValFloatHistogram
	}
	return chunkenc.ValFloat
}

func promSamples(pts []samplePoint) chunks.SampleSlice {
	out := make(chunks.SampleSlice, len(pts))
	for i, p := range pts {
		out[i] = promSample{t: p.t, f: p.f, fh: p.h}
	}
	return out
}

// seriesSet is a fixed storage.SeriesSet.
type seriesSet struct {
	series []storage.Series
	i      int
}

func (s *seriesSet) Next() bool {
	if s.i >= len(s.series) {
		return false
	}
	s.i++
	return true
}
func (s *seriesSet) At() storage.Series                { return s.series[s.i-1] }
func (s *seriesSet) Err() error                        { return nil }
func (s *seriesSet) Warnings() annotations.Annotations { return nil }

type errSeriesSet struct{ err error }

func (e errSeriesSet) Next() bool                        { return false }
func (e errSeriesSet) At() storage.Series                { return nil }
func (e errSeriesSet) Err() error                        { return e.err }
func (e errSeriesSet) Warnings() annotations.Annotations { return nil }

// toPromLabels converts our sorted label set to Prometheus' type.
func toPromLabels(ls model.Labels) labels.Labels {
	b := labels.NewScratchBuilder(len(ls))
	for _, l := range ls {
		b.Add(l.Name, l.Value)
	}
	b.Sort()
	return b.Labels()
}

func seriesIDList(ids []uint64) sqlb.SQL {
	parts := make([]sqlb.SQL, len(ids))
	for i, id := range ids {
		parts[i] = sqlb.Int(id)
	}
	return sqlb.Join(parts, ",")
}

func timeMilliToNs(ms int64) int64 {
	if ms == math.MinInt64 {
		return math.MinInt64
	}
	return ms * int64(1e6)
}

func remoteFilter(tenant string, ms []*labels.Matcher) store.RemoteFilter {
	f := store.RemoteFilter{Tenant: tenant}
	for _, m := range ms {
		if m.Name == labels.MetricName && m.Type == labels.MatchEqual {
			f.Metric = m.Value
			continue
		}
		op := map[labels.MatchType]string{
			labels.MatchEqual: "=", labels.MatchNotEqual: "!=",
			labels.MatchRegexp: "=~", labels.MatchNotRegexp: "!~",
		}[m.Type]
		f.Labels = append(f.Labels, store.LabelMatch{Name: m.Name, Op: op, Value: m.Value})
	}
	return f
}

func spansOfAny(in []any) []histogram.Span {
	out := make([]histogram.Span, len(in))
	for i, v := range in {
		m, _ := v.(map[string]any)
		out[i] = histogram.Span{Offset: int32Of(m["o"]), Length: uint32Of(m["l"])}
	}
	return out
}

func floatsOfAny(in []any) []float64 {
	out := make([]float64, len(in))
	for i, v := range in {
		out[i], _ = v.(float64)
	}
	return out
}

func int32Of(v any) int32 {
	switch x := v.(type) {
	case int32:
		return x
	case int64:
		return int32(x)
	case uint32:
		return int32(x)
	case uint64:
		return int32(x)
	}
	return 0
}

func uint32Of(v any) uint32 {
	switch x := v.(type) {
	case uint32:
		return x
	case int32:
		return uint32(x)
	case int64:
		return uint32(x)
	case uint64:
		return uint32(x)
	}
	return 0
}
