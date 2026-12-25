package store

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/sqlb"
)

// seriesIndexMax bounds the in-memory series index. Past it the index turns
// itself off and readers fall back to SQL over metrics_series; a config
// field would change the -print-config output.
const seriesIndexMax = 200_000

// SeriesRef is one series visible to a snapshot.
type SeriesRef struct {
	ID     uint64
	Labels model.Labels // sorted, includes __name__
}

// seriesEntry is one series of one tenant and the day range it has rows for.
// Gaps in the range only make the index a superset, which readers tolerate.
type seriesEntry struct {
	SeriesRef
	minDay, maxDay int64
}

// seriesIndex mirrors lake.metrics_series in memory, by tenant and metric.
// It covers every committed row up to snapshot upTo, and possibly more: a
// superset of a snapshot's series is harmless because extra series have no
// samples in it. It must never miss a series, so readers refresh it to at
// least their pinned version before use.
type seriesIndex struct {
	mu       sync.RWMutex
	upTo     int64
	n        int
	disabled bool
	tenants  map[string]map[string]map[uint64]*seriesEntry // tenant → metric → id
	// histTenants holds the metric names with native-histogram rows, per
	// tenant, so queries touching one can be routed without a catalog scan.
	histTenants map[string]map[string]struct{}
	refresh     sync.Mutex // one catalog refresh at a time
}

// seriesIndexCols are the metrics_series columns the series index loads.
var seriesIndexCols = sqlb.Fmt("tenant_id, day, series_id, metric_name, map_keys(labels), map_values(labels)")

func newSeriesIndex() *seriesIndex {
	return &seriesIndex{tenants: map[string]map[string]map[uint64]*seriesEntry{}, histTenants: map[string]map[string]struct{}{}}
}

// seriesRow is a metrics_series row as written (hot) or read back (lake).
type seriesRow struct {
	tenant string
	day    int64 // days since the Unix epoch, UTC
	id     uint64
	metric string
	labels model.Labels
}

// off reports whether the index is disabled (role or size).
func (ix *seriesIndex) off() bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.disabled
}

// seriesRowOf decodes a hot row built by SeriesRow.
func seriesRowOf(r []any) seriesRow {
	k, v := r[4].([]string), r[5].([]string)
	ls := make(model.Labels, len(k))
	for i := range k {
		ls[i] = model.Label{Name: k[i], Value: v[i]}
	}
	return seriesRow{tenant: r[0].(string), day: epochDay(r[1].(time.Time)), id: r[2].(uint64), metric: r[3].(string), labels: ls}
}

func epochDay(t time.Time) int64 { return t.UTC().Unix() / 86400 }

// add merges rows; the caller holds ix.mu for writing.
func (ix *seriesIndex) add(rows []seriesRow) {
	for _, r := range rows {
		if ix.disabled {
			return
		}
		byMetric := ix.tenants[r.tenant]
		if byMetric == nil {
			byMetric = map[string]map[uint64]*seriesEntry{}
			ix.tenants[r.tenant] = byMetric
		}
		byID := byMetric[r.metric]
		if byID == nil {
			byID = map[uint64]*seriesEntry{}
			byMetric[r.metric] = byID
		}
		if e := byID[r.id]; e != nil {
			e.minDay, e.maxDay = min(e.minDay, r.day), max(e.maxDay, r.day)
			continue
		}
		byID[r.id] = &seriesEntry{SeriesRef{r.id, r.labels}, r.day, r.day}
		if ix.n++; ix.n > seriesIndexMax {
			// The series entries are dropped, but the much smaller
			// histogram-name set stays: routing must keep working.
			ix.disabled, ix.tenants = true, nil
		}
	}
}

// noteHistogram records that a tenant has native-histogram rows for metric.
func (ix *seriesIndex) noteHistogram(tenant, metric string) {
	if metric == "" {
		return
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.histTenants == nil {
		ix.histTenants = map[string]map[string]struct{}{}
	}
	byMetric := ix.histTenants[tenant]
	if byMetric == nil {
		byMetric = map[string]struct{}{}
		ix.histTenants[tenant] = byMetric
	}
	byMetric[metric] = struct{}{}
}

// histogramNames returns the tenant's histogram metric names. The result is
// a snapshot; callers must not retain the map.
func (ix *seriesIndex) histogramNames(tenant string) []string {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	out := make([]string, 0, len(ix.histTenants[tenant]))
	for metric := range ix.histTenants[tenant] {
		out = append(out, metric)
	}
	return out
}

// hasHistograms reports whether the tenant has any histogram metric. It is a
// conservative in-memory check for the query cache path.
func (ix *seriesIndex) hasHistograms(tenant string) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return len(ix.histTenants[tenant]) > 0
}

// advanceLocal moves the index from pre to snap without a catalog query when
// the only commit in between is a local flush of rows: the index was current
// at pre and snap is the very next snapshot. Otherwise it reports false and
// the caller falls back to catchUp (the change feed).
func (ix *seriesIndex) advanceLocal(pre, snap int64, rows []seriesRow) bool {
	ix.refresh.Lock()
	defer ix.refresh.Unlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.disabled || ix.upTo < pre || snap != pre+1 {
		return false
	}
	ix.add(rows)
	ix.upTo = max(ix.upTo, snap)
	return true
}

// catchUp loads lake rows committed after upTo through version v.
func (ix *seriesIndex) catchUp(ctx context.Context, q queryer, v int64) error {
	ix.mu.RLock()
	done := ix.upTo >= v
	ix.mu.RUnlock()
	if done {
		return nil
	}
	ix.refresh.Lock()
	defer ix.refresh.Unlock()
	ix.mu.RLock()
	from, disabled := ix.upTo, ix.disabled
	ix.mu.RUnlock()
	if from >= v {
		return nil
	}
	// Each new catalog version used to cost two change-feed reads, one per
	// table, even when the commit touched neither (a log or span flush, a
	// compaction). Ask the catalog first which of the two tables got rows.
	wantSeries, wantHist := !disabled, true
	if from > 0 {
		series, hist, err := insertedInto(ctx, q, from, v)
		if err != nil {
			return fmt.Errorf("series index refresh: %w", err)
		}
		wantSeries, wantHist = wantSeries && series, hist
	}
	var batch []seriesRow
	if wantSeries {
		var sql sqlb.SQL
		if from == 0 {
			sql = sqlb.Fmt("SELECT %s FROM lake.metrics_series AT (VERSION => %s)", seriesIndexCols, sqlb.Int(v))
		} else {
			sql = sqlb.Fmt("SELECT %s FROM ducklake_table_insertions('lake', 'main', 'metrics_series', %s, %s)", seriesIndexCols, sqlb.Int(from+1), sqlb.Int(v))
		}
		rows, err := q.QueryContext(ctx, sql.String())
		if err != nil {
			return fmt.Errorf("series index refresh: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var r seriesRow
			var day time.Time
			var keys, vals []any
			if err := rows.Scan(&r.tenant, &day, &r.id, &r.metric, &keys, &vals); err != nil {
				return fmt.Errorf("series index refresh: %w", err)
			}
			r.day = epochDay(day)
			r.labels = make(model.Labels, len(keys))
			for i := range keys {
				r.labels[i] = model.Label{Name: keys[i].(string), Value: vals[i].(string)}
			}
			batch = append(batch, r)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("series index refresh: %w", err)
		}
	}
	hist, err := ix.loadHistogramNames(ctx, q, from, v, wantHist)
	if err != nil {
		return err
	}
	ix.mu.Lock()
	ix.add(batch)
	if ix.histTenants == nil {
		ix.histTenants = map[string]map[string]struct{}{}
	}
	for tenant, metrics := range hist {
		if ix.histTenants[tenant] == nil {
			ix.histTenants[tenant] = map[string]struct{}{}
		}
		for metric := range metrics {
			ix.histTenants[tenant][metric] = struct{}{}
		}
	}
	ix.upTo = max(ix.upTo, v)
	ix.mu.Unlock()
	return nil
}

// loadHistogramNames reads the tenants' histogram metric names committed in
// (from, v]; want false skips the read.
func (ix *seriesIndex) loadHistogramNames(ctx context.Context, q queryer, from, v int64, want bool) (map[string]map[string]struct{}, error) {
	hist := map[string]map[string]struct{}{}
	if !want {
		return hist, nil
	}
	var histSQL sqlb.SQL
	if from == 0 {
		histSQL = sqlb.Fmt("SELECT DISTINCT tenant_id, metric_name FROM lake.metrics_histograms AT (VERSION => %s)", sqlb.Int(v))
	} else {
		histSQL = sqlb.Fmt("SELECT DISTINCT tenant_id, metric_name FROM ducklake_table_insertions('lake', 'main', 'metrics_histograms', %s, %s)", sqlb.Int(from+1), sqlb.Int(v))
	}
	hrows, err := q.QueryContext(ctx, histSQL.String())
	if err != nil {
		return nil, fmt.Errorf("histogram index refresh: %w", err)
	}
	defer hrows.Close()
	for hrows.Next() {
		var tenant, metric string
		if err := hrows.Scan(&tenant, &metric); err != nil {
			return nil, fmt.Errorf("histogram index refresh: %w", err)
		}
		if hist[tenant] == nil {
			hist[tenant] = map[string]struct{}{}
		}
		hist[tenant][metric] = struct{}{}
	}
	if err := hrows.Err(); err != nil {
		return nil, fmt.Errorf("histogram index refresh: %w", err)
	}
	return hist, nil
}

// insertedIntoSQL lists which of metrics_series and metrics_histograms got
// rows in the snapshots (from, to]. DuckLake records a Parquet insert as
// inserted_into_table:<id> and an inlined one as inlined_insert:<id>.
const insertedIntoSQL = `SELECT DISTINCT t.table_name
	FROM %[1]s.ducklake_snapshot_changes c, %[1]s.ducklake_table t
	WHERE c.snapshot_id > %[2]d AND c.snapshot_id <= %[3]d
	  AND t.end_snapshot IS NULL
	  AND t.table_name IN ('metrics_series', 'metrics_histograms')
	  AND list_has_any(string_split(c.changes_made, ','),
	      ['inserted_into_table:' || t.table_id, 'inlined_insert:' || t.table_id])`

// insertedInto reports whether metrics_series and metrics_histograms got
// rows in the snapshots (from, to].
func insertedInto(ctx context.Context, q queryer, from, to int64) (series, hist bool, err error) {
	rows, err := q.QueryContext(ctx, fmt.Sprintf(insertedIntoSQL, metadataDB, from, to))
	if err != nil {
		return false, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return false, false, err
		}
		switch name {
		case "metrics_series":
			series = true
		case "metrics_histograms":
			hist = true
		}
	}
	return series, hist, rows.Err()
}

// prune drops series whose last row day is before cutoff (retention).
func (ix *seriesIndex) prune(cutoffDay int64) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for tenant, byMetric := range ix.tenants {
		for metric, byID := range byMetric {
			for id, e := range byID {
				if e.maxDay < cutoffDay {
					delete(byID, id)
					ix.n--
				}
			}
			if len(byID) == 0 {
				delete(byMetric, metric)
			}
		}
		if len(byMetric) == 0 {
			delete(ix.tenants, tenant)
		}
	}
}

// HistogramMetricNames returns the tenant's histogram metric names visible
// up to this snapshot. It refreshes the in-memory index if needed, so normal
// queries do not read the lake per request.
func (sn *Snapshot) HistogramMetricNames(ctx context.Context, tenant string) ([]string, error) {
	if err := sn.s.series.catchUp(ctx, sn.s.DB, sn.Version); err != nil {
		return nil, err
	}
	if sn.s.histSync != nil {
		if err := sn.s.histSync.sync(ctx, sn.s.series); err != nil && sn.s.log != nil {
			sn.s.log.Warn("sync hot histogram metric names", "err", err)
		}
	}
	return sn.s.series.histogramNames(tenant), nil
}

// NoteHistogramMetric records a native-histogram metric name with the series
// index. Writers call it for accepted histogram series; it is a no-op on a
// process without the index.
func (s *Store) NoteHistogramMetric(tenant, metric string) {
	s.series.noteHistogram(tenant, metric)
	if s.histSync != nil {
		s.histSync.note(tenant, metric)
	}
}

// HasHistogramMetrics is the in-memory check used to keep the results cache
// away from histogram queries. It may be behind a foreign flush; the query
// path refreshes it before routing.
func (s *Store) HasHistogramMetrics(tenant string) bool { return s.series.hasHistograms(tenant) }

// HistogramMetricNamesInMemory returns the histogram metric names the series
// index already knows, without refreshing it.
func (s *Store) HistogramMetricNamesInMemory(tenant string) []string {
	return s.series.histogramNames(tenant)
}

// MatchSeries returns the tenant's series with rows in [dayLo, dayHi]
// (epoch days) for which keep returns true, from the lake index and the
// snapshot's hot generations. metric narrows the lookup when not empty. ok
// is false when the index is off; callers then resolve series with SQL. The
// result may contain series without samples in this snapshot, never fewer.
func (sn *Snapshot) MatchSeries(ctx context.Context, tenant, metric string, dayLo, dayHi int64, keep func(model.Labels) bool) (out []SeriesRef, ok bool, err error) {
	ix := sn.s.series
	if err := ix.catchUp(ctx, sn.s.DB, sn.Version); err != nil {
		return nil, false, err
	}
	seen := map[uint64]bool{}
	match := func(id uint64, ls model.Labels, minDay, maxDay int64) {
		if seen[id] || maxDay < dayLo || minDay > dayHi || !keep(ls) {
			return
		}
		seen[id] = true
		out = append(out, SeriesRef{id, ls})
	}
	if !matchIndexSeries(ix, tenant, metric, match) {
		return nil, false, nil
	}
	matchGenSeries(sn.gens, tenant, metric, match)
	if err := sn.matchRemoteSeries(ctx, tenant, metric, match); err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func matchIndexSeries(ix *seriesIndex, tenant, metric string, match func(uint64, model.Labels, int64, int64)) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if ix.disabled {
		return false
	}
	byMetric := ix.tenants[tenant]
	if metric != "" {
		for _, e := range byMetric[metric] {
			match(e.ID, e.Labels, e.minDay, e.maxDay)
		}
		return true
	}
	for _, byID := range byMetric {
		for _, e := range byID {
			match(e.ID, e.Labels, e.minDay, e.maxDay)
		}
	}
	return true
}

func matchGenSeries(gens []*gen, tenant, metric string, match func(uint64, model.Labels, int64, int64)) {
	for _, g := range gens {
		g.seriesMu.RLock()
		for _, r := range g.series {
			if r.tenant == tenant && (metric == "" || r.metric == metric) {
				match(r.id, r.labels, r.day, r.day)
			}
		}
		g.seriesMu.RUnlock()
	}
}

func (sn *Snapshot) matchRemoteSeries(ctx context.Context, tenant, metric string, match func(uint64, model.Labels, int64, int64)) error {
	// A querier: series only the ingesters' hot data has so far.
	for _, p := range sn.remoteParts(ctx, MetricsSeries, math.MinInt64, seriesIndexCols, RemoteFilter{Tenant: tenant, Metric: metric}) {
		q := sqlb.Fmt("SELECT * FROM (%s) WHERE tenant_id = %s", p, sqlb.Str(tenant))
		if metric != "" {
			q = sqlb.Fmt("%s AND metric_name = %s", q, sqlb.Str(metric))
		}
		rows, err := sn.s.DB.QueryContext(ctx, q.String())
		if err != nil {
			return err
		}
		if err := matchSeriesRows(rows, match); err != nil {
			return err
		}
	}
	return nil
}

func matchSeriesRows(rows *sql.Rows, match func(uint64, model.Labels, int64, int64)) error {
	defer rows.Close()
	for rows.Next() {
		var r seriesRow
		var day time.Time
		var keys, vals []any
		if err := rows.Scan(&r.tenant, &day, &r.id, &r.metric, &keys, &vals); err != nil {
			return err
		}
		r.labels = make(model.Labels, len(keys))
		for i := range keys {
			r.labels[i] = model.Label{Name: keys[i].(string), Value: vals[i].(string)}
		}
		d := epochDay(day)
		match(r.id, r.labels, d, d)
	}
	return rows.Err()
}
