package promql

// Selectors: series and sample CTEs, vector, matrix and subquery selectors.

import (
	"fmt"
	"time"

	prommodel "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

func matcherSQL(m *labels.Matcher, col sqlb.SQL) sqlb.SQL {
	switch m.Type {
	case labels.MatchEqual:
		return sqlb.Fmt("%s = %s", col, strLit(m.Value))
	case labels.MatchNotEqual:
		return sqlb.Fmt("%s <> %s", col, strLit(m.Value))
	case labels.MatchRegexp:
		return sqlb.Fmt("regexp_full_match(%s, %s)", col, strLit("(?s:"+m.Value+")"))
	case labels.MatchNotRegexp:
		return sqlb.Fmt("NOT regexp_full_match(%s, %s)", col, strLit("(?s:"+m.Value+")"))
	}
	return sqlb.Fmt("true")
}

// Resolve all label matchers in the series index. Sample rows have no labels
// map: only metric-name predicates can also be pushed down to their scan.
func seriesConditions(tenant string, ms []*labels.Matcher, lo, hi int64) []sqlb.SQL {
	conds := make([]sqlb.SQL, 0, 2+len(ms))
	conds = append(conds,
		sqlb.Fmt("tenant_id = %s", strLit(tenant)),
		sqlb.Fmt("day BETWEEN %s AND %s", dateLit(lo), dateLit(hi)),
	)
	for _, m := range ms {
		col := sqlb.Fmt("prom_get(labels, %s)", strLit(m.Name))
		if m.Name == prommodel.MetricNameLabel {
			col = sqlb.Fmt("metric_name")
		}
		conds = append(conds, matcherSQL(m, col))
	}
	return conds
}

// seriesCTE selects (k, labels) for the matchers over days touching [lo, hi].
func (c *compiler) seriesCTE(ms []*labels.Matcher, lo, hi int64) sqlb.SQL {
	conds := seriesConditions(c.tenant, ms, lo, hi)
	return c.add(sqlb.Fmt("SELECT series_id AS k, any_value(labels) AS labels FROM %s WHERE %s GROUP BY series_id",
		c.sn.From(c.ctx, store.MetricsSeries), sqlb.Join(conds, " AND ")))
}

func sampleConditions(tenant string, ms []*labels.Matcher, lo, hi int64) []sqlb.SQL {
	conds := []sqlb.SQL{
		sqlb.Fmt("tenant_id = %s", strLit(tenant)),
		sqlb.Fmt("ts > %s AND ts <= %s", tsLit(lo), tsLit(hi)),
	}
	for _, m := range ms {
		if m.Name == prommodel.MetricNameLabel {
			conds = append(conds, matcherSQL(m, sqlb.Fmt("metric_name")))
		}
	}
	return conds
}

// metricOf returns the metric name an equality matcher fixes, or "".
func metricOf(ms []*labels.Matcher) string {
	for _, m := range ms {
		if m.Name == prommodel.MetricNameLabel && m.Type == labels.MatchEqual {
			return m.Value
		}
	}
	return ""
}

// samplesCTE selects (k, st, v) in (lo, hi] for the series in ser.
func (c *compiler) samplesCTE(ms []*labels.Matcher, ser sqlb.SQL, lo, hi int64) sqlb.SQL {
	conds := sampleConditions(c.tenant, ms, lo, hi)
	conds = append(conds, sqlb.Fmt("series_id IN (SELECT k FROM %s)", ser))
	return c.add(sqlb.Fmt("SELECT series_id AS k, epoch_ms(ts) AS st, value AS v FROM %s WHERE %s",
		c.sn.FromSince(c.ctx, store.MetricsSamples, lo*int64(time.Millisecond), store.RemoteFilter{Tenant: c.tenant, Metric: metricOf(ms)}), sqlb.Join(conds, " AND ")))
}

// window returns the data bounds needed to evaluate a selector over tm.
func window(tm timing, at *int64, offset, width int64) (lo, hi int64) {
	if at != nil {
		return *at - offset - width, *at - offset
	}
	return tm.start - offset - width, tm.end - offset
}

func (c *compiler) vectorSelector(vs *parser.VectorSelector, tm timing, withSt bool) (*rel, error) {
	at := c.resolveAt(vs.Timestamp, vs.StartOrEnd)
	off := vs.OriginalOffset.Milliseconds()
	lo, hi := window(tm, at, off, c.lookback)
	ser := c.seriesCTE(vs.LabelMatchers, lo, hi)
	smp := c.samplesCTE(vs.LabelMatchers, ser, lo, hi)
	e := evalAt(gt, at, off)
	sel := c.add(sqlb.Fmt(
		"SELECT s.k, g.t, arg_max_null(s.v, s.st) AS v, max(s.st) AS st FROM %s g JOIN %s s ON s.st > %s - %s AND s.st <= %s GROUP BY s.k, g.t",
		tm.steps, smp, e, sqlb.Int(c.lookback), e))
	cols := sqlb.Fmt("x.k, l.labels, x.t, x.v")
	if withSt {
		cols = sqlb.Fmt("%s, x.st", cols)
	}
	out := c.add(sqlb.Fmt("SELECT %s FROM %s x JOIN %s l ON l.k = x.k WHERE x.v IS NOT NULL", cols, sel, ser))
	return &rel{kind: kVector, cte: out, sel: vs}, nil
}

func (c *compiler) matrixSelector(ms *parser.MatrixSelector, tm timing) (*rel, error) {
	vs, ok := ms.VectorSelector.(*parser.VectorSelector)
	if !ok {
		return nil, unsupported("matrix selector over %T", ms.VectorSelector)
	}
	if vs.Anchored || vs.Smoothed {
		return nil, unsupported("anchored/smoothed range selectors")
	}
	at := c.resolveAt(vs.Timestamp, vs.StartOrEnd)
	off := vs.OriginalOffset.Milliseconds()
	rng := ms.Range.Milliseconds()
	lo, hi := window(tm, at, off, rng)
	ser := c.seriesCTE(vs.LabelMatchers, lo, hi)
	smp := c.samplesCTE(vs.LabelMatchers, ser, lo, hi)
	return &rel{kind: kMatrix, samples: smp, labels: ser, rangeMs: rng, offsetMs: off, at: at, sel: vs}, nil
}

const defaultSubqueryStep = 60000

func (c *compiler) subquery(sq *parser.SubqueryExpr, tm timing) (*rel, error) {
	at := c.resolveAt(sq.Timestamp, sq.StartOrEnd)
	off := sq.OriginalOffset.Milliseconds()
	rng := sq.Range.Milliseconds()
	step := sq.Step.Milliseconds()
	if step <= 0 {
		step = defaultSubqueryStep
	}
	lo, hi := window(tm, at, off, rng)
	start := step * floorDiv(lo, step)
	if start <= lo {
		start += step
	}
	if start > hi {
		start = hi // empty window still needs a valid grid
	}
	itm := c.timing(start, hi, step)
	inner, err := c.compile(sq.Expr, itm)
	if err != nil {
		return nil, err
	}
	if inner.kind != kVector {
		inner, err = c.asVector(inner, itm)
		if err != nil {
			return nil, err
		}
	}
	smp := c.add(sqlb.Fmt("SELECT k, t AS st, v FROM %s", inner.cte))
	lbl := c.add(sqlb.Fmt("SELECT k, any_value(labels) AS labels FROM %s GROUP BY k", inner.cte))
	return &rel{kind: kMatrix, samples: smp, labels: lbl, rangeMs: rng, offsetMs: off, at: at}, nil
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// asVector turns a scalar into a label-less vector (used by subqueries of scalars).
func (c *compiler) asVector(r *rel, tm timing) (*rel, error) {
	switch r.kind {
	case kVector:
		return r, nil
	case kScalar:
		if r.isConst {
			return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT hash(prom_empty()) AS k, prom_empty() AS labels, t, %s AS v FROM %s", lit(r.c), tm.steps))}, nil
		}
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT hash(prom_empty()) AS k, prom_empty() AS labels, t, v FROM %s", r.cte))}, nil
	}
	return nil, fmt.Errorf("expected instant vector or scalar, got %s", r.kind)
}

// scalarOperand returns an SQL expression for a scalar and the join it needs
// (joined on alias.t = <tcol>).
func scalarOperand(r *rel, alias string, tcol sqlb.SQL) (expr, join sqlb.SQL) {
	if r.isConst {
		return lit(r.c), sqlb.SQL{}
	}
	a := sqlb.Ident(alias)
	return sqlb.Fmt("%s.v", a), sqlb.Fmt(" JOIN %s %s ON %s.t = %s", r.cte, a, a, tcol)
}

// ---- range functions ----
