package logql

// Metric queries: the step grid, the evaluator's dispatch and the SQL fast path for grouped counts.

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
)

type vec struct {
	scalar bool
	sc     []promql.Point // scalar per step
	series map[string]*promql.Series
}

func newVec() *vec { return &vec{series: map[string]*promql.Series{}} }

func (v *vec) add(ls model.Labels, t int64, f float64) {
	k := ls.String()
	s, ok := v.series[k]
	if !ok {
		s = &promql.Series{Labels: ls}
		v.series[k] = s
	}
	s.Points = append(s.Points, promql.Point{T: t, V: f})
}

type grid struct{ start, end, step int64 }

func (g grid) steps() []int64 {
	var out []int64
	for t := g.start; t <= g.end; t += g.step {
		out = append(out, t)
	}
	return out
}

func (ev *evaluator) metricQuery(expr Expr, r Request) (*Result, error) {
	step := r.Step
	if step <= 0 {
		step = time.Duration(math.Max(math.Floor(r.End.Sub(r.Start).Seconds()/250), 1)) * time.Second
	}
	g := grid{r.Start.UnixMilli(), r.End.UnixMilli(), step.Milliseconds()}
	if r.Instant {
		g = grid{r.End.UnixMilli(), r.End.UnixMilli(), 1}
	}
	v, err := ev.eval(expr, g, nil)
	if err != nil {
		return nil, err
	}
	if v.scalar {
		if r.Instant {
			return &Result{Type: TypeScalar, Scalar: v.sc[0]}, nil
		}
		return &Result{Type: TypeMatrix, Series: []promql.Series{{Labels: model.Labels{}, Points: v.sc}}}, nil
	}
	out := make([]promql.Series, 0, len(v.series))
	for _, s := range v.series {
		sort.Slice(s.Points, func(i, j int) bool { return s.Points[i].T < s.Points[j].T })
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Labels.String() < out[j].Labels.String() })
	typ := TypeMatrix
	if r.Instant {
		typ = TypeVector
		if va, ok := expr.(*VectorAgg); ok && (va.Op == "sort" || va.Op == "sort_desc" || va.Op == "topk" || va.Op == "bottomk") {
			desc := va.Op != "sort" && va.Op != "bottomk"
			sort.SliceStable(out, func(i, j int) bool {
				if desc {
					return out[i].Points[0].V > out[j].Points[0].V
				}
				return out[i].Points[0].V < out[j].Points[0].V
			})
		}
	}
	return &Result{Type: typ, Series: out}, nil
}

// pushGrouping is set when a parent sum by/without can be folded into the
// SQL fast path of a count/bytes/rate range aggregation.
type pushGrouping struct{ g *Grouping }

func (ev *evaluator) eval(expr Expr, g grid, pg *pushGrouping) (*vec, error) {
	switch e := expr.(type) {
	case *Literal:
		v := &vec{scalar: true}
		for _, t := range g.steps() {
			v.sc = append(v.sc, promql.Point{T: t, V: e.Val})
		}
		return v, nil
	case *VectorLit:
		v := newVec()
		for _, t := range g.steps() {
			v.add(model.Labels{}, t, e.Val)
		}
		return v, nil
	case *LogExpr:
		return nil, bad(fmt.Errorf("log selector is not a metric expression; wrap it in a range aggregation like count_over_time(...[5m])"))
	case *RangeAgg:
		return ev.rangeAgg(e, g, pg)
	case *VectorAgg:
		var child *vec
		var err error
		if ra, ok := e.Inner.(*RangeAgg); ok && e.Op == "sum" && fastPathOK(ra) {
			if e.Grouping == nil && ra.Op == "count_over_time" {
				return ev.totalCount(ra, g)
			}
			child, err = ev.rangeAgg(ra, g, &pushGrouping{e.Grouping})
		} else {
			child, err = ev.eval(e.Inner, g, nil)
		}
		if err != nil {
			return nil, err
		}
		return vectorAgg(e, child), nil
	case *BinOp:
		l, err := ev.eval(e.L, g, nil)
		if err != nil {
			return nil, err
		}
		r, err := ev.eval(e.R, g, nil)
		if err != nil {
			return nil, err
		}
		return binOp(e, l, r, g)
	case *LabelReplace:
		inner, err := ev.eval(e.Inner, g, nil)
		if err != nil {
			return nil, err
		}
		return labelReplace(e, inner)
	}
	return nil, bad(fmt.Errorf("unsupported expression %T", expr))
}

var fastOps = map[string]bool{"count_over_time": true, "rate": true, "bytes_over_time": true, "bytes_rate": true}

// fastPathOK reports whether a range aggregation can be computed fully in SQL.
func fastPathOK(ra *RangeAgg) bool {
	if !fastOps[ra.Op] || ra.Grouping != nil {
		return false
	}
	_, rest := SplitPushdown(ra.Log.Stages)
	for _, s := range rest {
		dk, ok := s.(*DropKeep)
		if !ok || dk.Keep || len(dk.Matchers) > 0 {
			return false
		}
		for _, n := range dk.Names {
			if n != "__error__" && n != "__error_details__" {
				return false
			}
		}
	}
	return true
}

func groupExpr(gr *Grouping, col sqlb.SQL) sqlb.SQL {
	if gr == nil {
		return col
	}
	list := sqlb.Fmt("[]::VARCHAR[]")
	if len(gr.Labels) > 0 {
		list = sqlb.Fmt("%s::VARCHAR[]", sqlb.StrList(gr.Labels))
	}
	if gr.Without {
		return sqlfn.DropLabels(col, list)
	}
	return sqlfn.KeepLabels(col, list)
}
