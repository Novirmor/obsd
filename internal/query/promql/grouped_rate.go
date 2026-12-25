//go:build duckdb_arrow

package promql

import (
	stdcmp "cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/duckdb/duckdb-go/v2"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/util/kahansum"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/duckstream"
	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

type rateSum struct {
	sum, correction float64
	present         bool
}

type rateGroup struct {
	labels model.Labels
	grid   []rateSum
}

var errRateBudget = errors.New("use general range evaluator")

func matchGroupedRateExpr(top parser.Expr) (*parser.AggregateExpr, *parser.VectorSelector, int64, bool) {
	a, ok := top.(*parser.AggregateExpr)
	if !ok || a.Op != parser.SUM || a.Without || slices.Contains(a.Grouping, model.MetricName) {
		return nil, nil, 0, false
	}
	call, ok := unwrap(a.Expr).(*parser.Call)
	if !ok || call.Func.Name != "rate" || len(call.Args) != 1 {
		return nil, nil, 0, false
	}
	ms, ok := call.Args[0].(*parser.MatrixSelector)
	if !ok {
		return nil, nil, 0, false
	}
	vs, ok := ms.VectorSelector.(*parser.VectorSelector)
	// Multiple metric names can collide after rate drops __name__. Leave
	// that case and selector modifiers to the general evaluator.
	if !ok || vs.Name == "" || vs.Timestamp != nil || vs.StartOrEnd != 0 || vs.Anchored || vs.Smoothed || vs.OriginalOffset != 0 || vs.OriginalOffsetExpr != nil || ms.RangeExpr != nil {
		return nil, nil, 0, false
	}
	return a, vs, ms.Range.Milliseconds(), true
}

type rateSeriesIndex struct {
	groups  map[string]*rateGroup
	byID    map[uint64]*rateGroup
	ids     []uint64
	keyBuf  []byte
	indexed bool
}

func (idx *rateSeriesIndex) addSeries(id uint64, ls model.Labels, n, maxIDs int) bool {
	ls = ls.Normalize()
	// Length framing is unambiguous even for UTF-8 label names containing delimiters.
	idx.keyBuf = idx.keyBuf[:0]
	for _, l := range ls {
		idx.keyBuf = strconv.AppendInt(idx.keyBuf, int64(len(l.Name)), 10)
		idx.keyBuf = append(idx.keyBuf, ':')
		idx.keyBuf = append(idx.keyBuf, l.Name...)
		idx.keyBuf = strconv.AppendInt(idx.keyBuf, int64(len(l.Value)), 10)
		idx.keyBuf = append(idx.keyBuf, ':')
		idx.keyBuf = append(idx.keyBuf, l.Value...)
	}
	g := idx.groups[string(idx.keyBuf)]
	if g == nil {
		if (len(idx.groups)+1)*n > 256*1024 {
			return false
		}
		g = &rateGroup{ls, make([]rateSum, n)}
		idx.groups[string(idx.keyBuf)] = g
	}
	idx.ids = append(idx.ids, id)
	idx.byID[id] = g
	return len(idx.ids) <= maxIDs
}

func (e *Engine) resolveGroupedRateSeries(ctx context.Context, c *compiler, a *parser.AggregateExpr, vs *parser.VectorSelector, lo, hi int64, n int) (*rateSeriesIndex, bool, error) {
	const maxIDs = 64 * 1024
	idx := &rateSeriesIndex{groups: map[string]*rateGroup{}, byID: map[uint64]*rateGroup{}}
	refs, indexed, err := c.sn.MatchSeries(ctx, c.tenant, vs.Name, epochDay(lo), epochDay(hi), func(ls model.Labels) bool {
		for _, m := range vs.LabelMatchers {
			if !m.Matches(ls.Get(m.Name)) {
				return false
			}
		}
		return true
	})
	if err != nil {
		return nil, false, execErr(ctx, err)
	}
	idx.indexed = indexed
	if indexed {
		idx.byID = make(map[uint64]*rateGroup, len(refs))
		idx.ids = make([]uint64, 0, len(refs))
		for _, r := range refs {
			keep := keepGroupingLabels(r.Labels, a.Grouping)
			if !idx.addSeries(r.ID, keep, n, maxIDs) {
				return nil, false, nil
			}
		}
		return idx, true, nil
	}
	if ok, err := e.resolveGroupedRateSeriesFromDB(ctx, idx, c, a, vs, lo, hi, n, maxIDs); !ok || err != nil {
		return nil, ok, err
	}
	return idx, true, nil
}

func keepGroupingLabels(ls model.Labels, grouping []string) model.Labels {
	keep := make(model.Labels, 0, len(grouping))
	for _, name := range grouping {
		if v := ls.Get(name); v != "" {
			keep = append(keep, model.Label{Name: name, Value: v})
		}
	}
	return keep
}

func (e *Engine) resolveGroupedRateSeriesFromDB(ctx context.Context, idx *rateSeriesIndex, c *compiler, a *parser.AggregateExpr, vs *parser.VectorSelector, lo, hi int64, n, maxIDs int) (bool, error) {
	groupExpr := sqlfn.KeepLabels(sqlb.Fmt("any_value(labels)"), strList(a.Grouping))
	meta := sqlb.Fmt(`SELECT series_id, map_keys(%s), map_values(%s) FROM %s WHERE %s GROUP BY series_id ORDER BY series_id LIMIT %s`,
		groupExpr, groupExpr, c.sn.From(ctx, store.MetricsSeries), sqlb.Join(seriesConditions(c.tenant, vs.LabelMatchers, lo, hi), " AND "), sqlb.Int(maxIDs+1))
	rows, err := e.st.Query(ctx, meta)
	if err != nil {
		return false, execErr(ctx, err)
	}
	defer rows.Close()
	for rows.Next() {
		var id uint64
		var keys, vals []any
		if err := rows.Scan(&id, &keys, &vals); err != nil {
			return false, execErr(ctx, err)
		}
		ls := make(model.Labels, len(keys))
		for i := range keys {
			ls[i] = model.Label{Name: keys[i].(string), Value: vals[i].(string)}
		}
		if !idx.addSeries(id, ls, n, maxIDs) {
			return false, nil
		}
	}
	return true, execErr(ctx, rows.Err())
}

func scanGroupedRatePoints(ctx context.Context, conn *sql.Conn, q string, lo int64, byID map[uint64]*rateGroup) (*pointStore, map[uint64]*seriesPoints, bool, time.Duration, error) {
	ps := &pointStore{base: lo}
	points := make(map[uint64]*seriesPoints, len(byID))
	total := 0
	var lastID uint64
	var last *seriesPoints
	lastKnown := false
	consume := func(ks []uint64, ts []int64, vs []float64) error {
		total += len(ks)
		if total > 5*1024*1024 {
			return errRateBudget
		}
		for i := range ks {
			if !lastKnown || ks[i] != lastID {
				lastID, lastKnown, last = ks[i], true, nil
				if _, ok := byID[lastID]; ok {
					if last = points[lastID]; last == nil {
						last = ps.newSeriesPoints()
						points[lastID] = last
					}
				}
			}
			if last != nil {
				ps.add(last, ts[i], vs[i])
			}
		}
		return ctx.Err()
	}
	streamed := duckstream.Available()
	var scanTime time.Duration
	readStart := time.Now()
	err := conn.Raw(func(raw any) error {
		if streamed {
			return duckstream.ScanU64I64F64(ctx, raw.(driver.Conn), q, consume)
		}
		reader, err := duckdb.NewArrowFromConn(raw.(driver.Conn))
		if err != nil {
			return err
		}
		r, err := reader.QueryContext(ctx, q)
		if err != nil {
			return err
		}
		defer r.Release()
		scanTime = time.Since(readStart)
		for r.Next() {
			rec := r.RecordBatch()
			if err := consume(rec.Column(0).(*array.Uint64).Uint64Values(), rec.Column(1).(*array.Int64).Int64Values(), rec.Column(2).(*array.Float64).Float64Values()); err != nil {
				return err
			}
		}
		return r.Err()
	})
	return ps, points, streamed, scanTime, err
}

func evalGroupedRatePoints(ctx context.Context, tm timing, width int64, ps *pointStore, byID map[uint64]*rateGroup, points map[uint64]*seriesPoints) error {
	var resets []int
	var scratch []sqlfn.Point
	byTime := func(a, b sqlfn.Point) int { return stdcmp.Compare(a.T, b.T) }
	for id, g := range byID {
		sp := points[id]
		if sp == nil || sp.n < 2 {
			continue
		}
		scratch = ps.decode(sp, scratch[:0])
		if !slices.IsSortedFunc(scratch, byTime) {
			slices.SortStableFunc(scratch, byTime)
		}
		resets = resets[:0]
		for j := 1; j < len(scratch); j++ {
			if scratch[j].F < scratch[j-1].F {
				resets = append(resets, j)
			}
		}
		if err := g.addSeries(ctx, tm, width, scratch, resets); err != nil {
			return err
		}
	}
	return nil
}

// groupedRate recognizes only sum by (...) (rate(float_selector[range])).
// A nil result without error requests the general evaluator on the same snapshot.
func (e *Engine) groupedRate(ctx context.Context, c *compiler, top parser.Expr, tm timing) (*Result, error) {
	a, vs, width, ok := matchGroupedRateExpr(top)
	if !ok {
		return nil, nil
	}
	lo, hi := tm.start-width, tm.end
	n := int((tm.end-tm.start)/tm.step + 1)
	if n <= 0 || n > 11000 || hi-lo >= math.MaxUint32 {
		return nil, nil
	}
	started := time.Now()
	idx, withinBudget, err := e.resolveGroupedRateSeries(ctx, c, a, vs, lo, hi, n)
	if err != nil || !withinBudget {
		return nil, err
	}
	res := &Result{Type: TypeMatrix}
	if len(idx.ids) == 0 {
		return res, nil
	}
	resolved := time.Now()
	lakeFilter := sqlb.Join(sampleConditions(c.tenant, vs.LabelMatchers, lo, hi), " AND ")
	where := sqlb.Join(sampleConditions(c.tenant, nil, lo, hi), " AND ")
	remote := store.RemoteFilter{Tenant: c.tenant, Metric: vs.Name}
	if len(idx.byID) <= seriesInListMax && c.selective(ctx, vs.Name, idx.indexed, len(idx.byID), lo, hi) {
		remote.SeriesIDs = make([]uint64, 0, len(idx.byID))
		for id := range idx.byID {
			remote.SeriesIDs = append(remote.SeriesIDs, id)
		}
		where = sqlb.Fmt("%s AND series_id IN (SELECT unnest([%s]::UBIGINT[]))", where, idList(idx.byID))
	}
	relation := c.sn.SampleValuesByIDSince(ctx, lakeFilter, lo*int64(time.Millisecond), remote)
	conn, err := e.st.DB.Conn(ctx)
	if err != nil {
		return nil, execErr(ctx, err)
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil) // load the catalog once, see store.Query
	if err != nil {
		return nil, execErr(ctx, err)
	}
	defer tx.Rollback()
	q := sqlb.Fmt(`SELECT series_id, epoch_ms(ts), value FROM %s WHERE %s AND value IS NOT NULL`, relation, where)
	readStart := time.Now()
	ps, points, streamed, scanTime, err := scanGroupedRatePoints(ctx, conn, q.String(), lo, idx.byID)
	if ps != nil {
		defer ps.release()
	}
	var transferTime, evalTime time.Duration
	if err == nil {
		transferTime = time.Since(readStart) - scanTime
		evalStart := time.Now()
		err = evalGroupedRatePoints(ctx, tm, width, ps, idx.byID, points)
		evalTime = time.Since(evalStart)
	}
	if errors.Is(err, errRateBudget) {
		return nil, nil
	}
	if err != nil {
		return nil, execErr(ctx, err)
	}
	for _, g := range idx.groups {
		s := Series{Labels: g.labels}
		for i, p := range g.grid {
			if p.present {
				s.Points = append(s.Points, Point{tm.start + int64(i)*tm.step, p.sum + p.correction})
			}
		}
		if len(s.Points) > 0 {
			res.Series = append(res.Series, s)
		}
	}
	slices.SortFunc(res.Series, func(a, b Series) int { return strings.Compare(a.Labels.String(), b.Labels.String()) })
	e.opts.Log.DebugContext(ctx, "grouped rate", "series", len(idx.ids), "indexed", idx.indexed, "streamed", streamed, "groups", len(idx.groups), "labels", resolved.Sub(started), "native_query", scanTime, "read_vectors", transferTime, "sort_rate_and_sum", evalTime)
	return res, nil
}

func (g *rateGroup) addSeries(ctx context.Context, tm timing, width int64, pts []sqlfn.Point, resets []int) error {
	lo, hi, ri := 0, 0, 0
	for i := range g.grid {
		if i%32 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		end := tm.start + int64(i)*tm.step
		begin := end - width
		for hi < len(pts) && pts[hi].T <= end {
			hi++
		}
		for lo < hi && pts[lo].T <= begin {
			lo++
		}
		if hi-lo < 2 {
			continue
		}
		delta := pts[hi-1].F - pts[lo].F
		for ri < len(resets) && resets[ri] <= lo {
			ri++
		}
		for _, j := range resets[ri:] {
			if j >= hi {
				break
			}
			delta += pts[j-1].F
		}
		v := sqlfn.Extrapolate(pts[lo], pts[hi-1].T, hi-lo-1, delta, begin, end, true, true)
		p := &g.grid[i]
		p.sum, p.correction = kahansum.Inc(v, p.sum, p.correction)
		p.present = true
	}
	return nil
}

// epochDay is the UTC day of a Unix-millisecond time, as metrics_series.day.

// selective reports whether the selected series are a clear minority of the
// metric's series in the window, so that filtering them inside the scan
// pays for its semi join (~4 ms on 400k rows when nothing is filtered out).
func (c *compiler) selective(ctx context.Context, metric string, indexed bool, selected int, lo, hi int64) bool {
	if !indexed || metric == "" {
		return true
	}
	all, ok, err := c.sn.MatchSeries(ctx, c.tenant, metric, epochDay(lo), epochDay(hi), func(model.Labels) bool { return true })
	if err != nil || !ok {
		return true
	}
	return selected*5 < len(all)*4
}

// seriesInListMax bounds the literal IN list of the grouped-rate scan.
const seriesInListMax = 8192

func idList(byID map[uint64]*rateGroup) sqlb.SQL {
	ids := make([]sqlb.SQL, 0, len(byID))
	for id := range byID {
		ids = append(ids, sqlb.Int(id))
	}
	return sqlb.Join(ids, ",")
}

// pointStore buffers the scanned points of the selected series in fixed
// blocks of 12-byte points (ms offset from base in 32 bits, value): a
// []sqlfn.Point per series cost 16 bytes per point plus the copies of
// append doubling, 265 MB allocated for the 4.5M points of the large job.
// Blocks are cut from larger slabs, so a series wastes at most part of
// its last block.
type pointStore struct {
	base   int64
	slab   []pointBlock
	slabs  []*[]pointBlock
	spSlab []seriesPoints
}

const (
	pointBlockLen  = 256
	pointSlabLen   = 64
	maxPooledSlabs = 64
)

var pointSlabPool = sync.Pool{
	New: func() any {
		s := make([]pointBlock, pointSlabLen)
		return &s
	},
}

type pointBlock struct {
	n int
	t [pointBlockLen]uint32
	v [pointBlockLen]float64
}

type seriesPoints struct {
	blocks []*pointBlock
	n      int
}

func (st *pointStore) newSeriesPoints() *seriesPoints {
	if len(st.spSlab) == 0 {
		st.spSlab = make([]seriesPoints, 64)
	}
	sp := &st.spSlab[0]
	st.spSlab = st.spSlab[1:]
	return sp
}

func (st *pointStore) add(sp *seriesPoints, t int64, v float64) {
	var b *pointBlock
	if k := len(sp.blocks); k > 0 && sp.blocks[k-1].n < pointBlockLen {
		b = sp.blocks[k-1]
	} else {
		if len(st.slab) == 0 {
			spPtr := pointSlabPool.Get().(*[]pointBlock)
			st.slabs = append(st.slabs, spPtr)
			st.slab = *spPtr
		}
		b, st.slab = &st.slab[0], st.slab[1:]
		sp.blocks = append(sp.blocks, b)
	}
	b.t[b.n], b.v[b.n] = uint32(t-st.base), v
	b.n++
	sp.n++
}

func (st *pointStore) release() {
	n := min(len(st.slabs), maxPooledSlabs)
	for _, spPtr := range st.slabs[:n] {
		s := *spPtr
		for i := range s {
			s[i].n = 0
		}
		pointSlabPool.Put(spPtr)
	}
	st.slabs = nil
	st.slab = nil
}

// decode appends sp's points, in arrival order, to dst.
func (st *pointStore) decode(sp *seriesPoints, dst []sqlfn.Point) []sqlfn.Point {
	dst = slices.Grow(dst, sp.n)
	for _, b := range sp.blocks {
		for i := 0; i < b.n; i++ {
			dst = append(dst, sqlfn.Point{T: st.base + int64(b.t[i]), F: b.v[i]})
		}
	}
	return dst
}
