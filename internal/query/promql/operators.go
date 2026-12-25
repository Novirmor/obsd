package promql

// Aggregations and binary operators.

import (
	"fmt"
	"math"

	prommodel "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
)

func (c *compiler) aggregate(e *parser.AggregateExpr, tm timing) (*rel, error) {
	child, err := c.compile(e.Expr, tm)
	if err != nil {
		return nil, err
	}
	if child.kind != kVector {
		return nil, fmt.Errorf("aggregation over %s", child.kind)
	}
	var grp sqlb.SQL
	switch {
	case e.Without:
		grp = sqlfn.DropLabels(xLabels, strList(append(append([]string{}, e.Grouping...), prommodel.MetricNameLabel)))
	case len(e.Grouping) > 0:
		grp = sqlfn.KeepLabels(xLabels, strList(e.Grouping))
	default:
		grp = sqlb.Fmt("prom_empty()")
	}
	var param *rel
	if e.Param != nil {
		if param, err = c.compile(e.Param, tm); err != nil {
			return nil, err
		}
	}
	group := func(agg sqlb.SQL) *rel {
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
			"SELECT hash(g) AS k, g AS labels, t, v FROM (SELECT %s AS g, x.t, %s AS v FROM %s x GROUP BY g, x.t)", grp, agg, child.cte))}
	}
	switch e.Op {
	case parser.SUM:
		return group(sqlb.Fmt("fsum(x.v)")), nil
	case parser.AVG:
		return group(sqlb.Fmt("fsum(x.v) / count(*)")), nil
	case parser.COUNT:
		return group(sqlb.Fmt("count(*)::DOUBLE")), nil
	case parser.GROUP:
		return group(sqlb.Fmt("1.0::DOUBLE")), nil
	case parser.MIN:
		return group(sqlb.Fmt("coalesce(min(x.v) FILTER (WHERE NOT isnan(x.v)), 'NaN'::DOUBLE)")), nil
	case parser.MAX:
		return group(sqlb.Fmt("coalesce(max(x.v) FILTER (WHERE NOT isnan(x.v)), 'NaN'::DOUBLE)")), nil
	case parser.STDDEV:
		return group(sqlb.Fmt("stddev_pop(x.v)")), nil
	case parser.STDVAR:
		return group(sqlb.Fmt("var_pop(x.v)")), nil
	case parser.QUANTILE:
		q, err := constArg(param, "quantile")
		if err != nil {
			return nil, err
		}
		switch {
		case math.IsNaN(q):
			return group(sqlb.Fmt("'NaN'::DOUBLE")), nil
		case q < 0:
			return group(sqlb.Fmt("'-Infinity'::DOUBLE")), nil
		case q > 1:
			return group(sqlb.Fmt("'Infinity'::DOUBLE")), nil
		}
		return group(sqlb.Fmt("quantile_cont(x.v, %s)", sqlb.Float(q))), nil
	case parser.TOPK, parser.BOTTOMK:
		kf, err := constArg(param, e.Op.String())
		if err != nil {
			return nil, err
		}
		k := int64(kf)
		if k < 1 {
			return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT * FROM %s WHERE false", child.cte))}, nil
		}
		order := sqlb.Fmt("isnan(x.v), x.v DESC, x.labels ASC")
		if e.Op == parser.BOTTOMK {
			order = sqlb.Fmt("isnan(x.v), x.v ASC, x.labels ASC")
		}
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
			"SELECT x.k, x.labels, x.t, x.v FROM %s x QUALIFY row_number() OVER (PARTITION BY %s, x.t ORDER BY %s) <= %s",
			child.cte, grp, order, sqlb.Int(k)))}, nil
	case parser.COUNT_VALUES:
		if param == nil || param.kind != kString {
			return nil, fmt.Errorf("count_values: expected string parameter")
		}
		if !validLabelName(param.str) {
			return nil, fmt.Errorf("invalid label name %q", param.str)
		}
		lg := sqlfn.SetLabel(grp, strLit(param.str), sqlb.Fmt("prom_fmt(x.v)"))
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
			"SELECT hash(g) AS k, g AS labels, t, v FROM (SELECT %s AS g, x.t, count(*)::DOUBLE AS v FROM %s x GROUP BY g, x.t)", lg, child.cte))}, nil
	}
	return nil, unsupported("aggregation %s", e.Op)
}

// ---- binary operators ----

func arith(op parser.ItemType, a, b sqlb.SQL) sqlb.SQL {
	switch op {
	case parser.ADD:
		return sqlb.Fmt("(%s + %s)", a, b)
	case parser.SUB:
		return sqlb.Fmt("(%s - %s)", a, b)
	case parser.MUL:
		return sqlb.Fmt("(%s * %s)", a, b)
	case parser.DIV:
		return sqlb.Fmt("(%s / %s)", a, b)
	case parser.MOD:
		return sqlb.Fmt("prom_mod(%s, %s)", a, b)
	case parser.POW:
		return sqlb.Fmt("prom_pow(%s, %s)", a, b)
	case parser.ATAN2:
		return sqlb.Fmt("prom_atan2(%s, %s)", a, b)
	}
	return sqlb.Fmt("NULL")
}

func cmp(op parser.ItemType, a, b sqlb.SQL) sqlb.SQL {
	m := map[parser.ItemType]string{
		parser.EQLC: "prom_eq", parser.NEQ: "prom_ne", parser.GTR: "prom_gt",
		parser.GTE: "prom_ge", parser.LSS: "prom_lt", parser.LTE: "prom_le",
	}[op]
	return sqlb.Fmt("%s(%s, %s)", sqlb.Ident(m), a, b)
}

func evalConst(op parser.ItemType, a, b float64) float64 {
	switch op {
	case parser.ADD:
		return a + b
	case parser.SUB:
		return a - b
	case parser.MUL:
		return a * b
	case parser.DIV:
		return a / b
	case parser.MOD:
		return math.Mod(a, b)
	case parser.POW:
		return math.Pow(a, b)
	case parser.ATAN2:
		return math.Atan2(a, b)
	}
	var t bool
	switch op {
	case parser.EQLC:
		t = a == b
	case parser.NEQ:
		t = a != b
	case parser.GTR:
		t = a > b
	case parser.GTE:
		t = a >= b
	case parser.LSS:
		t = a < b
	case parser.LTE:
		t = a <= b
	}
	if t {
		return 1
	}
	return 0
}

func (c *compiler) binary(e *parser.BinaryExpr, tm timing) (*rel, error) {
	l, err := c.compile(e.LHS, tm)
	if err != nil {
		return nil, err
	}
	r, err := c.compile(e.RHS, tm)
	if err != nil {
		return nil, err
	}
	op := e.Op
	isCmp := op.IsComparisonOperator()
	switch {
	case l.kind == kScalar && r.kind == kScalar:
		if l.isConst && r.isConst {
			return &rel{kind: kScalar, isConst: true, c: evalConst(op, l.c, r.c)}, nil
		}
		le, lj := scalarOperand(l, "a", gt)
		re, rj := scalarOperand(r, "b", gt)
		v := arith(op, le, re)
		if isCmp {
			v = sqlb.Fmt("CASE WHEN %s THEN 1.0 ELSE 0.0 END", cmp(op, le, re))
		}
		return &rel{kind: kScalar, cte: c.add(sqlb.Fmt("SELECT g.t, %s AS v FROM %s g%s%s", v, tm.steps, lj, rj))}, nil
	case l.kind == kVector && r.kind == kScalar:
		return c.vectorScalar(op, l, r, true, e.ReturnBool), nil
	case l.kind == kScalar && r.kind == kVector:
		return c.vectorScalar(op, r, l, false, e.ReturnBool), nil
	case l.kind == kVector && r.kind == kVector:
		return c.vectorVector(e, l, r)
	}
	return nil, fmt.Errorf("binary %s between %s and %s", op, l.kind, r.kind)
}

func (c *compiler) vectorScalar(op parser.ItemType, vec, sc *rel, vecLeft, returnBool bool) *rel {
	se, join := scalarOperand(sc, "s", xt)
	xv := sqlb.Fmt("x.v")
	a, b := xv, se
	if !vecLeft {
		a, b = se, xv
	}
	from := sqlb.Fmt("%s x%s", vec.cte, join)
	if op.IsComparisonOperator() {
		cond := cmp(op, a, b)
		if returnBool {
			return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
				"SELECT x.k, %s AS labels, x.t, CASE WHEN %s THEN 1.0 ELSE 0.0 END AS v FROM %s", dropNameSQL(xLabels), cond, from))}
		}
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT x.k, x.labels, x.t, x.v FROM %s WHERE %s", from, cond))}
	}
	return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
		"SELECT x.k, %s AS labels, x.t, %s AS v FROM %s", dropNameSQL(xLabels), arith(op, a, b), from))}
}

func sigExpr(alias string, m *parser.VectorMatching) sqlb.SQL {
	lbl := sqlb.Fmt("%s.labels", sqlb.Ident(alias))
	if m != nil && m.On {
		return sqlb.Fmt("hash(%s)", sqlfn.KeepLabels(lbl, strList(m.MatchingLabels)))
	}
	var ign []string
	if m != nil {
		ign = append(ign, m.MatchingLabels...)
	}
	return sqlb.Fmt("hash(%s)", sqlfn.DropLabels(lbl, strList(append(ign, prommodel.MetricNameLabel))))
}

func (c *compiler) vectorVector(e *parser.BinaryExpr, l, r *rel) (*rel, error) {
	m := e.VectorMatching
	if m == nil {
		m = &parser.VectorMatching{Card: parser.CardOneToOne}
	}
	lh := c.add(sqlb.Fmt("SELECT x.*, %s AS h FROM %s x", sigExpr("x", m), l.cte))
	rh := c.add(sqlb.Fmt("SELECT x.*, %s AS h FROM %s x", sigExpr("x", m), r.cte))
	switch e.Op {
	case parser.LAND:
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT l.k, l.labels, l.t, l.v FROM %s l SEMI JOIN %s r ON l.t = r.t AND l.h = r.h", lh, rh))}, nil
	case parser.LUNLESS:
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT l.k, l.labels, l.t, l.v FROM %s l ANTI JOIN %s r ON l.t = r.t AND l.h = r.h", lh, rh))}, nil
	case parser.LOR:
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
			"SELECT hash(labels) AS k, labels, t, v FROM (SELECT labels, t, v FROM %s UNION ALL SELECT r.labels, r.t, r.v FROM %s r ANTI JOIN %s l ON l.t = r.t AND l.h = r.h)",
			l.cte, rh, lh))}, nil
	}
	many, one := "l", "r"
	if m.Card == parser.CardOneToMany {
		many, one = "r", "l"
	}
	lbl := sqlb.Fmt("%s.labels", sqlb.Ident(many))
	isCmp := e.Op.IsComparisonOperator()
	if !isCmp || e.ReturnBool {
		lbl = dropNameSQL(lbl)
	}
	if m.Card == parser.CardOneToOne {
		if m.On {
			lbl = sqlfn.KeepLabels(lbl, strList(m.MatchingLabels))
		} else if len(m.MatchingLabels) > 0 {
			lbl = sqlfn.DropLabels(lbl, strList(m.MatchingLabels))
		}
	}
	for _, inc := range m.Include {
		lbl = sqlfn.SetLabel(lbl, strLit(inc), sqlb.Fmt("prom_get(%s.labels, %s)", sqlb.Ident(one), strLit(inc)))
	}
	join := sqlb.Fmt("%s l JOIN %s r ON l.t = r.t AND l.h = r.h", lh, rh)
	lv, rv := sqlb.Fmt("l.v"), sqlb.Fmt("r.v")
	if isCmp {
		cond := cmp(e.Op, lv, rv)
		if e.ReturnBool {
			return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
				"SELECT hash(labels) AS k, labels, t, v FROM (SELECT %s AS labels, l.t, CASE WHEN %s THEN 1.0 ELSE 0.0 END AS v FROM %s)", lbl, cond, join))}, nil
		}
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
			"SELECT hash(labels) AS k, labels, t, v FROM (SELECT %s AS labels, l.t, l.v FROM %s WHERE %s)", lbl, join, cond))}, nil
	}
	return &rel{kind: kVector, cte: c.add(sqlb.Fmt(
		"SELECT hash(labels) AS k, labels, t, v FROM (SELECT %s AS labels, l.t, %s AS v FROM %s)", lbl, arith(e.Op, lv, rv), join))}, nil
}
