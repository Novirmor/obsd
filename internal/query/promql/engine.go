package promql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/prometheus/prometheus/model/histogram"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

type Point struct {
	T int64
	V float64
}

// HistogramPoint is one native histogram sample. H is a float histogram, the
// form Prometheus' engine computes in and the JSON API renders.
type HistogramPoint struct {
	T int64
	H *histogram.FloatHistogram
}

type Series struct {
	Labels     model.Labels
	Points     []Point
	Histograms []HistogramPoint
}

// Result types follow the Prometheus HTTP API.
const (
	TypeMatrix = "matrix"
	TypeVector = "vector"
	TypeScalar = "scalar"
	TypeString = "string"
)

type Result struct {
	Type     string
	Series   []Series
	Scalar   Point
	String   string
	SQL      string   // generated SQL, for debugging
	Warnings []string // non-fatal query warnings (e.g. partial hot read)
}

type Options struct {
	Lookback      time.Duration
	Timeout       time.Duration
	MaxPoints     int
	MaxSamples    int64
	MaxConcurrent int
	Log           *slog.Logger
}

type Engine struct {
	st     *store.Store
	opts   Options
	cache  *resultsCache // nil: off
	sem    chan struct{}
	parser parser.Parser
	prom   *promqlref.Engine // histogram queries (D2)
	qSeq   atomic.Uint64     // scopes go-fast temp table names
}

func NewEngine(st *store.Store, opts Options) *Engine {
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	if opts.MaxConcurrent <= 0 {
		opts.MaxConcurrent = 4
	}
	if opts.Lookback <= 0 {
		opts.Lookback = 5 * time.Minute
	}
	prom := promqlref.NewEngine(promqlref.EngineOpts{
		Logger:                   opts.Log,
		MaxSamples:               int(opts.MaxSamples),
		Timeout:                  opts.Timeout,
		LookbackDelta:            opts.Lookback,
		EnableAtModifier:         true,
		EnableNegativeOffset:     true,
		NoStepSubqueryIntervalFn: func(int64) int64 { return 60000 },
	})
	return &Engine{st: st, opts: opts, sem: make(chan struct{}, opts.MaxConcurrent), parser: parser.NewParser(parser.Options{}), prom: prom}
}

// Error categories used by the HTTP API.
var (
	ErrBadData   = errors.New("bad_data")
	ErrExecution = errors.New("execution")
	ErrTimeout   = errors.New("timeout")
)

type QueryError struct {
	Kind error
	Err  error
}

func (e *QueryError) Error() string { return e.Err.Error() }
func (e *QueryError) Unwrap() error { return e.Kind }

func badData(err error) error { return &QueryError{ErrBadData, err} }

// Parse validates an expression.
func (e *Engine) Parse(q string) (parser.Expr, error) {
	expr, err := e.parser.ParseExpr(q)
	if err != nil {
		return nil, badData(err)
	}
	return expr, nil
}

// Instant evaluates q at ts.
func (e *Engine) Instant(ctx context.Context, tenant, q string, ts time.Time) (*Result, error) {
	return e.exec(ctx, tenant, q, ts.UnixMilli(), ts.UnixMilli(), 0, true)
}

// Range evaluates q over [start, end] every step.
func (e *Engine) Range(ctx context.Context, tenant, q string, start, end time.Time, step time.Duration) (*Result, error) {
	if step <= 0 {
		return nil, badData(fmt.Errorf("zero or negative query resolution step widths are not accepted. Try a positive integer"))
	}
	if end.Before(start) {
		return nil, badData(fmt.Errorf("end timestamp must not be before start time"))
	}
	if n := end.Sub(start)/step + 1; e.opts.MaxPoints > 0 && int(n) > e.opts.MaxPoints {
		return nil, badData(fmt.Errorf("exceeded maximum resolution of %d points per timeseries. Try decreasing the query resolution (?step=XX)", e.opts.MaxPoints))
	}
	s := start.UnixMilli()
	en := end.UnixMilli()
	st := step.Milliseconds()
	en = s + (en-s)/st*st
	if e.cache != nil && !e.inMemoryHistogramQuery(tenant, q) {
		return e.cachedRange(ctx, tenant, q, s, en, st)
	}
	return e.exec(ctx, tenant, q, s, en, st, false)
}

func (e *Engine) exec(ctx context.Context, tenant, q string, start, end, step int64, instant bool) (res *Result, err error) {
	expr, err := e.Parse(q)
	if err != nil {
		return nil, err
	}
	select {
	case e.sem <- struct{}{}:
		defer func() { <-e.sem }()
	case <-ctx.Done():
		return nil, &QueryError{ErrTimeout, ctx.Err()}
	}
	if e.opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.opts.Timeout)
		defer cancel()
	}
	sn, err := e.st.Acquire(ctx, store.SignalMetrics)
	if err != nil {
		return nil, &QueryError{ErrExecution, err}
	}
	defer sn.Release()
	defer func() {
		if res != nil && err == nil {
			res.Warnings = sn.Warnings()
		}
	}()

	// Histogram queries use Prometheus' engine (D2); every other query keeps
	// the SQL path below.
	names, err := sn.HistogramMetricNames(ctx, tenant)
	if err != nil {
		return nil, &QueryError{ErrExecution, err}
	}
	if touchesHistogram(expr, names) {
		return e.execProm(ctx, sn, tenant, q, start, end, step, instant)
	}

	c := &compiler{
		ctx: ctx,
		sn:  sn, tenant: tenant, lookback: e.opts.Lookback.Milliseconds(), qStart: start, qEnd: end,
		qid: e.qSeq.Add(1), steps: map[[3]int64]sqlb.SQL{},
	}
	tm := c.timing(start, end, step)

	top := unwrap(expr)
	if !instant {
		if res, err := e.groupedRate(ctx, c, top, tm); res != nil || err != nil {
			return res, err
		}
	}
	if instant {
		if ms, ok := top.(*parser.MatrixSelector); ok {
			return e.rawMatrix(ctx, c, ms, tm)
		}
	}
	r, err := c.compile(expr, tm)
	if err != nil {
		var ue *UnsupportedError
		if errors.As(err, &ue) {
			return nil, badData(err)
		}
		return nil, badData(err)
	}
	if len(c.gofast) > 0 {
		defer e.dropGoFast(c)
		if err := e.materializeGoFast(ctx, c, sn); err != nil {
			return nil, execErr(ctx, err)
		}
	}
	switch r.kind {
	case kString:
		if !instant {
			return nil, badData(fmt.Errorf("invalid expression type \"string\" for range query, must be Scalar or instant Vector"))
		}
		return &Result{Type: TypeString, String: r.str, Scalar: Point{T: start}}, nil
	case kMatrix:
		return nil, badData(fmt.Errorf("invalid expression type \"range vector\" for range query, must be Scalar or instant Vector"))
	case kScalar:
		return e.runScalar(ctx, c, r, tm, instant)
	}
	sqlText := c.sql(sqlb.Fmt("SELECT map_keys(labels), map_values(labels), t, v FROM %s ORDER BY t", r.cte))
	res, err = e.collect(ctx, sqlText, true)
	if err != nil {
		return nil, err
	}
	res.SQL = sqlText.String()
	if instant {
		res.Type = TypeVector
		sortInstant(res.Series, top)
	} else {
		res.Type = TypeMatrix
		sort.Slice(res.Series, func(i, j int) bool { return res.Series[i].Labels.String() < res.Series[j].Labels.String() })
	}
	return res, nil
}

func (e *Engine) runScalar(ctx context.Context, c *compiler, r *rel, tm timing, instant bool) (*Result, error) {
	var pts []Point
	if r.isConst {
		for t := tm.start; t <= tm.end; t += tm.step {
			pts = append(pts, Point{t, r.c})
		}
	} else {
		sqlText := c.sql(sqlb.Fmt("SELECT t, v FROM %s ORDER BY t", r.cte))
		rows, err := e.st.Query(ctx, sqlText)
		if err != nil {
			return nil, execErr(ctx, err)
		}
		defer rows.Close()
		for rows.Next() {
			var p Point
			var v sql.NullFloat64
			if err := rows.Scan(&p.T, &v); err != nil {
				return nil, execErr(ctx, err)
			}
			p.V = v.Float64
			if !v.Valid {
				p.V = math.NaN()
			}
			pts = append(pts, p)
		}
		if err := rows.Err(); err != nil {
			return nil, execErr(ctx, err)
		}
	}
	if instant {
		if len(pts) == 0 {
			pts = []Point{{tm.start, math.NaN()}}
		}
		return &Result{Type: TypeScalar, Scalar: pts[0]}, nil
	}
	return &Result{Type: TypeMatrix, Series: []Series{{Labels: model.Labels{}, Points: pts}}}, nil
}

func (e *Engine) rawMatrix(ctx context.Context, c *compiler, ms *parser.MatrixSelector, tm timing) (*Result, error) {
	r, err := c.matrixSelector(ms, tm)
	if err != nil {
		return nil, badData(err)
	}
	ev := evalAt(sqlb.Int(tm.start), r.at, r.offsetMs)
	sqlText := c.sql(sqlb.Fmt(
		"SELECT map_keys(l.labels), map_values(l.labels), s.st, s.v FROM %s s JOIN %s l ON l.k = s.k WHERE s.v IS NOT NULL AND s.st > %s - %s AND s.st <= %s ORDER BY s.st",
		r.samples, r.labels, ev, sqlb.Int(r.rangeMs), ev))
	res, err := e.collect(ctx, sqlText, false)
	if err != nil {
		return nil, err
	}
	res.Type = TypeMatrix
	sort.Slice(res.Series, func(i, j int) bool { return res.Series[i].Labels.String() < res.Series[j].Labels.String() })
	return res, nil
}

func execErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return &QueryError{ErrTimeout, fmt.Errorf("query timed out: %w", ctx.Err())}
	}
	return &QueryError{ErrExecution, err}
}

// collect groups (keys, values, t, v) rows into series by label set.
func (e *Engine) collect(ctx context.Context, sqlText sqlb.SQL, dupCheck bool) (*Result, error) {
	rows, err := e.st.Query(ctx, sqlText)
	if err != nil {
		return nil, execErr(ctx, err)
	}
	defer rows.Close()
	idx := map[string]int{}
	res := &Result{}
	for rows.Next() {
		var ks, vs []any
		var t int64
		var v sql.NullFloat64
		if err := rows.Scan(&ks, &vs, &t, &v); err != nil {
			return nil, execErr(ctx, err)
		}
		f := v.Float64
		if !v.Valid {
			f = math.NaN()
		}
		var key strings.Builder
		ls := make(model.Labels, 0, len(ks))
		for i := range ks {
			k, _ := ks[i].(string)
			val, _ := vs[i].(string)
			ls = append(ls, model.Label{Name: k, Value: val})
			key.WriteString(k)
			key.WriteByte(0)
			key.WriteString(val)
			key.WriteByte(1)
		}
		i, ok := idx[key.String()]
		if !ok {
			i = len(res.Series)
			idx[key.String()] = i
			res.Series = append(res.Series, Series{Labels: ls.Normalize()})
		}
		pts := res.Series[i].Points
		if dupCheck && len(pts) > 0 && pts[len(pts)-1].T == t {
			return nil, &QueryError{ErrExecution, fmt.Errorf("vector cannot contain metrics with the same labelset")}
		}
		res.Series[i].Points = append(pts, Point{t, f})
	}
	if err := rows.Err(); err != nil {
		return nil, execErr(ctx, err)
	}
	return res, nil
}

// sortInstant orders an instant vector like Prometheus for sort functions,
// and by labels otherwise.
func sortInstant(ss []Series, top parser.Expr) {
	byLabels := func(i, j int) bool { return ss[i].Labels.String() < ss[j].Labels.String() }
	call, ok := top.(*parser.Call)
	if !ok {
		sort.SliceStable(ss, byLabels)
		return
	}
	val := func(i int) float64 { return ss[i].Points[0].V }
	switch call.Func.Name {
	case "sort":
		sort.SliceStable(ss, func(i, j int) bool { return lessNaNLast(val(i), val(j)) })
	case "sort_desc":
		sort.SliceStable(ss, func(i, j int) bool { return lessNaNLast(-val(i), -val(j)) })
	case "sort_by_label", "sort_by_label_desc":
		var names []string
		for _, a := range call.Args[1:] {
			if s, ok := a.(*parser.StringLiteral); ok {
				names = append(names, s.Val)
			}
		}
		desc := call.Func.Name == "sort_by_label_desc"
		sort.SliceStable(ss, func(i, j int) bool {
			for _, n := range names {
				a, b := ss[i].Labels.Get(n), ss[j].Labels.Get(n)
				if a != b {
					if desc {
						return naturalLess(b, a)
					}
					return naturalLess(a, b)
				}
			}
			if desc {
				return ss[j].Labels.String() < ss[i].Labels.String()
			}
			return byLabels(i, j)
		})
	default:
		sort.SliceStable(ss, byLabels)
	}
}

func lessNaNLast(a, b float64) bool {
	if math.IsNaN(a) {
		return false
	}
	if math.IsNaN(b) {
		return true
	}
	return a < b
}

func naturalLess(a, b string) bool { return a < b }

// ---- go-fast range functions ----------------------------------------------

// materializeGoFast evaluates every go-fast range function of a compiled
// query and fills its temp table, so the main SQL can read the result like
// any other CTE. Samples are read in series-ID batches; each series is
// evaluated over the step grid before reading the next.
func (e *Engine) materializeGoFast(ctx context.Context, c *compiler, sn *store.Snapshot) error {
	conn, err := e.st.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, gf := range c.gofast {
		if err := e.evalGoFast(ctx, conn, gf, sn, c.tenant); err != nil {
			return fmt.Errorf("%s: %w", gf.fn, err)
		}
	}
	return nil
}

func (e *Engine) dropGoFast(c *compiler) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, gf := range c.gofast {
		if _, err := e.st.DB.ExecContext(ctx, sqlb.Fmt("DROP TABLE IF EXISTS memory.main.%s", sqlb.Ident(gf.table)).String()); err != nil {
			e.opts.Log.Warn("temporary query table left behind", "table", gf.table, "err", err)
		}
	}
}

func (gf *goFast) matchedSeriesOrder(ctx context.Context, conn *sql.Conn, sn *store.Snapshot, tenant string) ([]uint64, error) {
	serConds := seriesConditions(tenant, gf.matchers, gf.lo, gf.hi)
	serQ := sqlb.Fmt("SELECT DISTINCT series_id FROM %s WHERE %s ORDER BY series_id",
		sn.From(ctx, store.MetricsSeries), sqlb.Join(serConds, " AND "))
	srows, err := conn.QueryContext(ctx, serQ.String())
	if err != nil {
		return nil, err
	}
	defer srows.Close()
	var order []uint64
	for srows.Next() {
		var sid uint64
		if err := srows.Scan(&sid); err != nil {
			return nil, err
		}
		order = append(order, sid)
	}
	return order, srows.Err()
}

func (gf *goFast) evalSeriesChunk(ctx context.Context, conn *sql.Conn, app *duckdb.Appender, samples, where sqlb.SQL, chunk []uint64, pts *[]sqlfn.Point) error {
	ids := make([]sqlb.SQL, 0, len(chunk))
	for _, sid := range chunk {
		ids = append(ids, sqlb.Int(sid))
	}
	smpQ := sqlb.Fmt(`SELECT series_id, list(epoch_ms(ts) ORDER BY ts), list(value ORDER BY ts) FROM %s WHERE %s AND value IS NOT NULL AND series_id BETWEEN %s::UBIGINT AND %s::UBIGINT AND series_id IN (%s) GROUP BY series_id`,
		samples, where, sqlb.Int(chunk[0]), sqlb.Int(chunk[len(chunk)-1]), sqlb.Join(ids, ","))
	rows, err := conn.QueryContext(ctx, smpQ.String())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var sid uint64
		var sts, vs []any
		if err := rows.Scan(&sid, &sts, &vs); err != nil {
			return err
		}
		if cap(*pts) < len(sts) {
			*pts = make([]sqlfn.Point, len(sts))
		}
		buf := (*pts)[:len(sts)]
		for j := range sts {
			buf[j] = sqlfn.Point{T: sts[j].(int64), F: vs[j].(float64)}
		}
		if err := gf.appendSeries(ctx, app, sid, buf); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (e *Engine) evalGoFast(ctx context.Context, conn *sql.Conn, gf *goFast, sn *store.Snapshot, tenant string) error {
	if _, err := conn.ExecContext(ctx, sqlb.Fmt(
		"CREATE TABLE memory.main.%s (k UBIGINT, t BIGINT, v DOUBLE)", sqlb.Ident(gf.table)).String()); err != nil {
		return err
	}
	// Keep chunks adjacent in the on-disk series_id sort order. Labels are
	// joined by the final SQL, rather than copied through Go at every step.
	order, err := gf.matchedSeriesOrder(ctx, conn, sn, tenant)
	if err != nil || len(order) == 0 {
		return err
	}

	// Samples grouped into per-series lists: DuckDB does the heavy scan and
	// sort natively. Evaluated in series chunks so the list materialization
	// stays bounded (one giant GROUP BY over tens of millions of samples can
	// exhaust the DuckDB memory limit).
	where := sqlb.Join(sampleConditions(tenant, gf.matchers, gf.lo, gf.hi), " AND ")
	samples := sn.From(ctx, store.MetricsSamples)
	// The read connection owns the active result set. Use a separate one for
	// the appender so we can emit each series immediately and reuse its buffer.
	writer, err := e.st.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer writer.Close()
	return writer.Raw(func(dc any) (err error) {
		app, err := duckdb.NewAppender(dc.(driver.Conn), "memory", "main", gf.table)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, app.CloseWithCancel(ctx)) }()
		var pts []sqlfn.Point
		const seriesPerChunk = 250
		for i := 0; i < len(order); i += seriesPerChunk {
			end := min(i+seriesPerChunk, len(order))
			if err := gf.evalSeriesChunk(ctx, conn, app, samples, where, order[i:end], &pts); err != nil {
				return err
			}
		}
		return nil
	})
}

func (gf *goFast) appendSeries(ctx context.Context, app *duckdb.Appender, sid uint64, pts []sqlfn.Point) error {
	w0 := 0
	w1 := 0 // window is pts[w0:w1]
	for t := gf.start; t <= gf.end; t += gf.step {
		if err := ctx.Err(); err != nil {
			return err
		}
		rs := t - gf.off - gf.rng
		re := t - gf.off
		for w1 < len(pts) && pts[w1].T <= re {
			w1++
		}
		for w0 < w1 && pts[w0].T <= rs {
			w0++
		}
		if w0 >= w1 {
			continue
		}
		v, ok := sqlfn.EvalRange(gf.fn, pts[w0:w1], rs, re, t, gf.arg)
		if !ok {
			continue
		}
		if err := app.AppendRow(sid, t, v); err != nil {
			return err
		}
	}
	return nil
}
