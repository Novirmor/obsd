// Package promql translates PromQL expressions into DuckDB SQL.
//
// Every AST node compiles to a CTE. Instant vectors have the columns
// (k UBIGINT, labels MAP(VARCHAR,VARCHAR), t BIGINT, v DOUBLE) where t is the
// evaluation step (unix ms) and k identifies the label set within the CTE.
// Scalars have (t, v). Range vectors are not materialized: they are a samples
// CTE (k, st, v) plus a labels CTE (k, labels) that range functions join
// against the step grid.
package promql

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

type valKind int

const (
	kScalar valKind = iota
	kVector
	kMatrix
	kString
)

func (k valKind) String() string {
	return [...]string{"scalar", "instant vector", "range vector", "string"}[k]
}

type rel struct {
	kind valKind
	cte  sqlb.SQL // vector / scalar CTE

	isConst bool
	c       float64
	str     string

	// range vectors
	samples  sqlb.SQL // CTE (k, st, v)
	labels   sqlb.SQL // CTE (k, labels)
	rangeMs  int64
	offsetMs int64
	at       *int64
	sel      *parser.VectorSelector // source selector, when known
}

type timing struct {
	steps            sqlb.SQL
	start, end, step int64
}

type compiler struct {
	ctx          context.Context // of the one query this compiler serves
	sn           *store.Snapshot
	tenant       string
	lookback     int64
	qStart, qEnd int64
	qid          uint64 // unique per query; scopes fast-path temp tables
	gofast       []*goFast
	ctes         []sqlb.SQL
	n            int
	steps        map[[3]int64]sqlb.SQL
}

// goFast is a range function evaluated in Go instead of SQL: one ordered
// scan of the selector's samples and a sliding window per series, like
// Prometheus. The SQL cross join of samples x steps (O(n*steps) rows, with
// list aggregation into a UDF) is the slow path and only remains for
// subquery-backed range vectors.
type goFast struct {
	table    string
	fn       string
	matchers []*labels.Matcher
	off, rng int64
	lo, hi   int64 // sample fetch window (ms)
	// evaluation grid
	start, end, step int64
	arg              float64
}

// UnsupportedError marks valid PromQL this engine does not implement.
type UnsupportedError struct{ What string }

func (e *UnsupportedError) Error() string { return "unsupported: " + e.What }

func unsupported(f string, a ...any) error { return &UnsupportedError{fmt.Sprintf(f, a...)} }

func (c *compiler) add(sql sqlb.SQL) sqlb.SQL {
	c.n++
	name := sqlb.Fmt("c%s", sqlb.Int(c.n))
	c.ctes = append(c.ctes, sqlb.Fmt("%s AS (%s)", name, sql))
	return name
}

func (c *compiler) timing(start, end, step int64) timing {
	if step <= 0 {
		step = 1
	}
	key := [3]int64{start, end, step}
	if name, ok := c.steps[key]; ok {
		return timing{name, start, end, step}
	}
	name := c.add(sqlb.Fmt("SELECT range AS t FROM range(%s::BIGINT, %s::BIGINT, %s::BIGINT)", sqlb.Int(start), sqlb.Int(end+1), sqlb.Int(step)))
	c.steps[key] = name
	return timing{name, start, end, step}
}

func (c *compiler) sql(final sqlb.SQL) sqlb.SQL {
	return sqlb.Fmt("WITH %s\n%s", sqlb.Join(c.ctes, ",\n"), final)
}

// ---- literals ----

func lit(f float64) sqlb.SQL {
	switch {
	case math.IsNaN(f):
		return sqlb.Fmt("'NaN'::DOUBLE")
	case math.IsInf(f, 1):
		return sqlb.Fmt("'Infinity'::DOUBLE")
	case math.IsInf(f, -1):
		return sqlb.Fmt("'-Infinity'::DOUBLE")
	}
	return sqlb.Fmt("(%s)::DOUBLE", sqlb.Float(f))
}

func strLit(s string) sqlb.SQL { return sqlb.Str(s) }

func strList(ss []string) sqlb.SQL {
	if len(ss) == 0 {
		return sqlb.Fmt("[]::VARCHAR[]")
	}
	return sqlb.Fmt("%s::VARCHAR[]", sqlb.StrList(ss))
}

func mapLit(ls map[string]string) sqlb.SQL {
	if len(ls) == 0 {
		return sqlb.Fmt("prom_empty()")
	}
	keys := make([]string, 0, len(ls))
	for k := range ls {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	vals := make([]string, len(keys))
	for i, k := range keys {
		vals[i] = ls[k]
	}
	return sqlb.Fmt("map(%s, %s)", strList(keys), strList(vals))
}

func tsLit(ms int64) sqlb.SQL {
	return sqlb.Fmt("TIMESTAMP %s", sqlb.Str(time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05.000")))
}

func dateLit(ms int64) sqlb.SQL {
	return sqlb.Fmt("DATE %s", sqlb.Str(time.UnixMilli(ms).UTC().Format("2006-01-02")))
}

// gt is the step column g.t, the evaluation time of most selectors.
var gt = sqlb.Fmt("g.t")

// evalAt is the evaluation time of a selector at grid time col.
func evalAt(col sqlb.SQL, at *int64, offset int64) sqlb.SQL {
	if at != nil {
		return sqlb.Fmt("%s::BIGINT", sqlb.Int(*at-offset))
	}
	if offset != 0 {
		return sqlb.Fmt("(%s - %s)", col, sqlb.Int(offset))
	}
	return col
}

func (c *compiler) resolveAt(ts *int64, startOrEnd parser.ItemType) *int64 {
	switch startOrEnd {
	case parser.START:
		v := c.qStart
		return &v
	case parser.END:
		v := c.qEnd
		return &v
	}
	return ts
}

// ---- compile ----

func (c *compiler) compile(e parser.Expr, tm timing) (*rel, error) {
	switch e := e.(type) {
	case *parser.NumberLiteral:
		return &rel{kind: kScalar, isConst: true, c: e.Val}, nil
	case *parser.StringLiteral:
		return &rel{kind: kString, str: e.Val}, nil
	case *parser.ParenExpr:
		return c.compile(e.Expr, tm)
	case *parser.StepInvariantExpr:
		return c.compile(e.Expr, tm)
	case *parser.UnaryExpr:
		r, err := c.compile(e.Expr, tm)
		if err != nil || e.Op != parser.SUB {
			return r, err
		}
		switch r.kind {
		case kScalar:
			if r.isConst {
				return &rel{kind: kScalar, isConst: true, c: -r.c}, nil
			}
			return &rel{kind: kScalar, cte: c.add(sqlb.Fmt("SELECT t, -v AS v FROM %s", r.cte))}, nil
		case kVector:
			return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT k, %s AS labels, t, -v AS v FROM %s", dropNameSQL(sqlb.Fmt("labels")), r.cte))}, nil
		}
		return nil, fmt.Errorf("unary minus on %s", r.kind)
	case *parser.VectorSelector:
		return c.vectorSelector(e, tm, false)
	case *parser.MatrixSelector:
		return c.matrixSelector(e, tm)
	case *parser.SubqueryExpr:
		return c.subquery(e, tm)
	case *parser.Call:
		return c.call(e, tm)
	case *parser.AggregateExpr:
		return c.aggregate(e, tm)
	case *parser.BinaryExpr:
		return c.binary(e, tm)
	}
	return nil, unsupported("expression %T", e)
}

// ---- selectors ----

var (
	nanAwareMin = sqlb.Fmt("coalesce(min(s.v) FILTER (WHERE NOT isnan(s.v)), 'NaN'::DOUBLE)")
	nanAwareMax = sqlb.Fmt("coalesce(max(s.v) FILTER (WHERE NOT isnan(s.v)), 'NaN'::DOUBLE)")
)

func unwrap(e parser.Expr) parser.Expr {
	for {
		switch x := e.(type) {
		case *parser.ParenExpr:
			e = x.Expr
		case *parser.StepInvariantExpr:
			e = x.Expr
		default:
			return e
		}
	}
}

func constArg(r *rel, fn string) (float64, error) {
	if r.kind != kScalar || !r.isConst {
		return 0, unsupported("%s with a non-constant scalar parameter", fn)
	}
	return r.c, nil
}

// Columns and label expressions the compiler reuses.
var (
	xt            = sqlb.Fmt("x.t")
	xLabels       = sqlb.Fmt("x.labels")
	dropLeAndName = sqlfn.DropLabels(xLabels, sqlb.Fmt("['le', '__name__']"))
)
