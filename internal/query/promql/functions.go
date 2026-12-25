package promql

// Function calls: range functions (in SQL or the Go fast path), math, histogram and label functions.

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	prommodel "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
)

func (c *compiler) rangeWindow(m *rel, tm timing, agg sqlb.SQL) sqlb.SQL {
	e := evalAt(gt, m.at, m.offsetMs)
	return c.add(sqlb.Fmt(
		"SELECT s.k, g.t, %s AS v FROM %s g JOIN %s s ON s.st > %s - %s AND s.st <= %s WHERE s.v IS NOT NULL GROUP BY s.k, g.t",
		agg, tm.steps, m.samples, e, sqlb.Int(m.rangeMs), e))
}

func dropNameSQL(labels sqlb.SQL) sqlb.SQL { return sqlfn.DropLabels(labels, sqlb.Fmt("['__name__']")) }

func (c *compiler) withLabels(w sqlb.SQL, m *rel, dropName bool) sqlb.SQL {
	lbl := sqlb.Fmt("l.labels")
	if dropName {
		lbl = dropNameSQL(lbl)
	}
	return c.add(sqlb.Fmt("SELECT w.k, %s AS labels, w.t, w.v FROM %s w JOIN %s l ON l.k = w.k WHERE w.v IS NOT NULL", lbl, w, m.labels))
}

func (c *compiler) rangeFunc(name string, m *rel, tm timing, arg float64) (*rel, error) {
	if m.kind != kMatrix {
		return nil, fmt.Errorf("%s: expected range vector, got %s", name, m.kind)
	}
	var agg sqlb.SQL
	switch name {
	case "count_over_time":
		agg = sqlb.Fmt("count(*)::DOUBLE")
	case "sum_over_time":
		agg = sqlb.Fmt("fsum(s.v)")
	case "avg_over_time":
		agg = sqlb.Fmt("fsum(s.v) / count(*)")
	case "min_over_time":
		agg = nanAwareMin
	case "max_over_time":
		agg = nanAwareMax
	case "last_over_time":
		agg = sqlb.Fmt("arg_max(s.v, s.st)")
	case "present_over_time":
		agg = sqlb.Fmt("1.0::DOUBLE")
	default:
		if !sqlfn.RangeFuncs[name] {
			return nil, unsupported("function %s", name)
		}
		if m.sel != nil && m.at == nil {
			return c.goRangeFunc(name, m, tm, arg)
		}
		e := evalAt(gt, m.at, m.offsetMs)
		evt := evalAt(gt, m.at, 0)
		agg = sqlb.Fmt("prom_range(%s, list(s.st ORDER BY s.st), list(s.v ORDER BY s.st), %s - %s, %s, %s, %s)",
			strLit(name), e, sqlb.Int(m.rangeMs), e, evt, lit(arg))
	}
	w := c.rangeWindow(m, tm, agg)
	keepName := name == "last_over_time"
	return &rel{kind: kVector, cte: c.withLabels(w, m, !keepName)}, nil
}

// goRangeFunc compiles a range function over a plain selector to a temp
// table the engine fills by evaluating the function in Go with a sliding
// window per series (see Engine.materializeGoFast).
func (c *compiler) goRangeFunc(name string, m *rel, tm timing, arg float64) (*rel, error) {
	lo, hi := window(tm, nil, m.offsetMs, m.rangeMs)
	tbl := fmt.Sprintf("gofast_%d_%d", c.qid, len(c.gofast))
	c.gofast = append(c.gofast, &goFast{
		table: tbl, fn: name, matchers: m.sel.LabelMatchers, off: m.offsetMs, rng: m.rangeMs,
		lo: lo, hi: hi,
		start: tm.start, end: tm.end, step: tm.step, arg: arg,
	})
	return &rel{kind: kVector, cte: c.withLabels(sqlb.Fmt("memory.main.%s", sqlb.Ident(tbl)), m, name != "last_over_time")}, nil
}

// ---- function calls ----

func (c *compiler) callTimestamp(e *parser.Call, tm timing) (*rel, error) {
	if vs, ok := unwrap(e.Args[0]).(*parser.VectorSelector); ok {
		r, err := c.vectorSelector(vs, tm, true)
		if err != nil {
			return nil, err
		}
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT k, %s AS labels, t, st / 1000.0 AS v FROM %s", dropNameSQL(sqlb.Fmt("labels")), r.cte))}, nil
	}
	r, err := c.compile(e.Args[0], tm)
	if err != nil {
		return nil, err
	}
	return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT k, %s AS labels, t, t / 1000.0 AS v FROM %s", dropNameSQL(sqlb.Fmt("labels")), r.cte))}, nil
}

func (c *compiler) compileCallArgs(exprs parser.Expressions, tm timing) ([]*rel, error) {
	args := make([]*rel, len(exprs))
	for i, a := range exprs {
		r, err := c.compile(a, tm)
		if err != nil {
			return nil, err
		}
		args[i] = r
	}
	return args, nil
}

func (c *compiler) call(e *parser.Call, tm timing) (*rel, error) {
	name := e.Func.Name
	switch name {
	case "time":
		return &rel{kind: kScalar, cte: c.add(sqlb.Fmt("SELECT t, t / 1000.0 AS v FROM %s", tm.steps))}, nil
	case "pi":
		return &rel{kind: kScalar, isConst: true, c: math.Pi}, nil
	case "timestamp":
		return c.callTimestamp(e, tm)
	}

	args, err := c.compileCallArgs(e.Args, tm)
	if err != nil {
		return nil, err
	}

	if r, ok, err := c.callRangeOrShape(name, e, args, tm); ok || err != nil {
		return r, err
	}
	return c.callMathOrHistogram(name, args, tm)
}

func (c *compiler) callRangeOrShape(name string, e *parser.Call, args []*rel, tm timing) (*rel, bool, error) {
	switch name {
	case "rate", "increase", "delta", "irate", "idelta", "changes", "resets", "deriv",
		"count_over_time", "sum_over_time", "avg_over_time", "min_over_time", "max_over_time",
		"last_over_time", "present_over_time", "stddev_over_time", "stdvar_over_time":
		r, err := c.rangeFunc(name, args[0], tm, 0)
		return r, true, err
	case "predict_linear":
		d, err := constArg(args[1], name)
		if err != nil {
			return nil, true, err
		}
		r, err := c.rangeFunc(name, args[0], tm, d)
		return r, true, err
	case "quantile_over_time":
		q, err := constArg(args[0], name)
		if err != nil {
			return nil, true, err
		}
		r, err := c.rangeFunc(name, args[1], tm, q)
		return r, true, err
	case "absent_over_time":
		cnt, err := c.rangeFunc("count_over_time", args[0], tm, 0)
		if err != nil {
			return nil, true, err
		}
		return c.absent(cnt, args[0].sel, tm), true, nil
	case "absent":
		var vs *parser.VectorSelector
		if s, ok := unwrap(e.Args[0]).(*parser.VectorSelector); ok {
			vs = s
		}
		return c.absent(args[0], vs, tm), true, nil
	case "vector":
		r, err := c.asVector(args[0], tm)
		return r, true, err
	case "scalar":
		return &rel{kind: kScalar, cte: c.add(sqlb.Fmt(
			"SELECT g.t, CASE WHEN count(x.v) = 1 THEN any_value(x.v) ELSE 'NaN'::DOUBLE END AS v FROM %s g LEFT JOIN %s x ON x.t = g.t GROUP BY g.t",
			tm.steps, args[0].cte))}, true, nil
	case "sort", "sort_desc", "sort_by_label", "sort_by_label_desc":
		return args[0], true, nil
	case "label_replace":
		r, err := c.labelReplace(args)
		return r, true, err
	case "label_join":
		r, err := c.labelJoin(args)
		return r, true, err
	}
	return nil, false, nil
}

func (c *compiler) callMathOrHistogram(name string, args []*rel, tm timing) (*rel, error) {
	switch name {
	case "round":
		to, join := sqlb.Fmt("1.0::DOUBLE"), sqlb.SQL{}
		if len(args) > 1 {
			to, join = scalarOperand(args[1], "p", xt)
		}
		return c.mapValues(args[0], sqlb.Fmt("prom_round(x.v, %s)", to), join), nil
	case "clamp":
		lo, j1 := scalarOperand(args[1], "p1", xt)
		hi, j2 := scalarOperand(args[2], "p2", xt)
		r := c.mapValues(args[0], sqlb.Fmt("prom_clamp(x.v, %s, %s)", lo, hi), sqlb.Concat(j1, j2))
		// clamp with min > max returns nothing.
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT x.k, x.labels, x.t, x.v FROM %s x%s%s WHERE NOT (%s > %s)",
			r.cte, j1, j2, lo, hi))}, nil
	case "clamp_min", "clamp_max":
		p, j := scalarOperand(args[1], "p", xt)
		return c.mapValues(args[0], sqlb.Fmt("prom_%s(x.v, %s)", sqlb.Ident(name), p), j), nil
	case "histogram_quantile":
		q, j := scalarOperand(args[0], "p", xt)
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt(`SELECT hash(g) AS k, g AS labels, t, v FROM (
			SELECT %s AS g, x.t, prom_bucket_quantile(any_value(%s), list(x.labels['le']), list(x.v)) AS v
			FROM %s x%s WHERE x.labels['le'] IS NOT NULL GROUP BY g, x.t) WHERE v IS NOT NULL`, dropLeAndName, q, args[1].cte, j))}, nil
	case "day_of_month", "day_of_week", "day_of_year", "days_in_month", "hour", "minute", "month", "year":
		if len(args) == 0 {
			ts := c.add(sqlb.Fmt("SELECT hash(prom_empty()) AS k, prom_empty() AS labels, t, t / 1000.0 AS v FROM %s", tm.steps))
			args = append(args, &rel{kind: kVector, cte: ts}) //nolint:makezero // args is empty here
		}
		return c.mapValues(args[0], sqlb.Fmt("%s(x.v)", sqlb.Ident(sqlfn.MathFuncs[name])), sqlb.SQL{}), nil
	case "histogram_fraction":
		// Classic buckets as in Prometheus (BucketFraction, grouped like
		// histogram_quantile); native histograms are not stored.
		lo, j1 := scalarOperand(args[0], "p", xt)
		hi, j2 := scalarOperand(args[1], "p2", xt)
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt(`SELECT hash(g) AS k, g AS labels, t, v FROM (
			SELECT %s AS g, x.t, prom_bucket_fraction(any_value(%s), any_value(%s), list(x.labels['le']), list(x.v)) AS v
			FROM %s x%s%s WHERE x.labels['le'] IS NOT NULL GROUP BY g, x.t) WHERE v IS NOT NULL`, dropLeAndName, lo, hi, args[2].cte, j1, j2))}, nil
	case "histogram_count", "histogram_sum", "histogram_avg", "histogram_stddev", "histogram_stdvar":
		// These act only on native histogram samples; Prometheus ignores float
		// samples, which do not show up in the result. obsd stores floats only,
		// so the result is always empty.
		return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT x.k, x.labels, x.t, x.v FROM %s x WHERE false", args[len(args)-1].cte))}, nil
	}
	if udf, ok := sqlfn.MathFuncs[name]; ok {
		return c.mapValues(args[0], sqlb.Fmt("%s(x.v)", sqlb.Ident(udf)), sqlb.SQL{}), nil
	}
	return nil, unsupported("function %s", name)
}

// mapValues applies a value expression (over alias x) and drops __name__.
func (c *compiler) mapValues(r *rel, expr, join sqlb.SQL) *rel {
	return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT x.k, %s AS labels, x.t, %s AS v FROM %s x%s", dropNameSQL(xLabels), expr, r.cte, join))}
}

func (c *compiler) absent(r *rel, vs *parser.VectorSelector, tm timing) *rel {
	ls := map[string]string{}
	if vs != nil {
		seen := map[string]int{}
		for _, m := range vs.LabelMatchers {
			if m.Name != prommodel.MetricNameLabel {
				seen[m.Name]++
			}
		}
		for _, m := range vs.LabelMatchers {
			if m.Type == labels.MatchEqual && m.Name != prommodel.MetricNameLabel && seen[m.Name] == 1 && m.Value != "" {
				ls[m.Name] = m.Value
			}
		}
	}
	ml := mapLit(ls)
	return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT hash(%s) AS k, %s AS labels, g.t, 1.0::DOUBLE AS v FROM %s g ANTI JOIN %s x ON x.t = g.t",
		ml, ml, tm.steps, r.cte))}
}

var goTemplateVar = regexp.MustCompile(`\$\$|\$\{([^}]*)\}|\$([a-zA-Z0-9_]+)`)

// re2Replacement converts a Go regexp.Expand template to RE2 rewrite syntax.
func re2Replacement(repl string, re *regexp.Regexp) string {
	names := map[string]int{}
	for i, n := range re.SubexpNames() {
		if n != "" {
			names[n] = i
		}
	}
	var b strings.Builder
	last := 0
	for _, m := range goTemplateVar.FindAllStringSubmatchIndex(repl, -1) {
		b.WriteString(strings.ReplaceAll(repl[last:m[0]], `\`, `\\`))
		last = m[1]
		tok := repl[m[0]:m[1]]
		if tok == "$$" {
			b.WriteString("$")
			continue
		}
		var name string
		if m[2] >= 0 {
			name = repl[m[2]:m[3]]
		} else {
			name = repl[m[4]:m[5]]
		}
		idx := -1
		if n, err := strconv.Atoi(name); err == nil {
			idx = n
		} else if n, ok := names[name]; ok {
			idx = n
		}
		if idx >= 0 && idx <= re.NumSubexp() && idx <= 9 {
			fmt.Fprintf(&b, `\%d`, idx)
		}
	}
	b.WriteString(strings.ReplaceAll(repl[last:], `\`, `\\`))
	return b.String()
}

func (c *compiler) labelReplace(args []*rel) (*rel, error) {
	dst, repl, src, reStr := args[1].str, args[2].str, args[3].str, args[4].str
	anchored := "^(?s:" + reStr + ")$"
	re, err := regexp.Compile(anchored)
	if err != nil {
		return nil, fmt.Errorf("invalid regular expression in label_replace(): %s", reStr)
	}
	if !validLabelName(dst) {
		return nil, fmt.Errorf("invalid destination label name in label_replace(): %s", dst)
	}
	srcv := sqlb.Fmt("prom_get(x.labels, %s)", strLit(src))
	val := sqlb.Fmt("regexp_replace(%s, %s, %s)", srcv, strLit(anchored), strLit(re2Replacement(repl, re)))
	lbl := sqlb.Fmt("CASE WHEN regexp_full_match(%s, %s) THEN %s ELSE x.labels END",
		srcv, strLit("(?s:"+reStr+")"), sqlfn.SetLabel(xLabels, strLit(dst), val))
	return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT hash(labels) AS k, labels, t, v FROM (SELECT %s AS labels, x.t, x.v FROM %s x)", lbl, args[0].cte))}, nil
}

// validLabelName follows Prometheus 3 (UTF-8 label names).
func validLabelName(s string) bool { return s != "" && utf8.ValidString(s) }

func (c *compiler) labelJoin(args []*rel) (*rel, error) {
	dst, sep := args[1].str, args[2].str
	if !validLabelName(dst) {
		return nil, fmt.Errorf("invalid destination label name in label_join(): %s", dst)
	}
	var parts []sqlb.SQL
	for i, a := range args[3:] {
		if i > 0 {
			parts = append(parts, sqlb.Fmt(" || %s || ", strLit(sep)))
		}
		parts = append(parts, sqlb.Fmt("prom_get(x.labels, %s)", strLit(a.str)))
	}
	val := sqlb.Fmt("''")
	if len(parts) > 0 {
		val = sqlb.Concat(parts...)
	}
	return &rel{kind: kVector, cte: c.add(sqlb.Fmt("SELECT hash(labels) AS k, labels, t, v FROM (SELECT %s AS labels, x.t, x.v FROM %s x)",
		sqlfn.SetLabel(xLabels, strLit(dst), val), args[0].cte))}, nil
}

// ---- aggregations ----
