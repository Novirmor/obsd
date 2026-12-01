package logql

// Vector operations: grouping, vector aggregations, binary operators and label_replace.

import (
	"fmt"
	"math"
	"regexp"
	"sort"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
)

func applyGrouping(ls model.Labels, g *Grouping) model.Labels {
	set := map[string]bool{}
	for _, l := range g.Labels {
		set[l] = true
	}
	out := model.Labels{}
	for _, l := range ls {
		if set[l.Name] != g.Without {
			out = append(out, l)
		}
	}
	return out
}

type vecGroup struct {
	ls   model.Labels
	vals []float64
	mem  []*promql.Series
}

func vectorAgg(e *VectorAgg, child *vec) *vec {
	out := newVec()
	if child.scalar {
		return out
	}
	steps := groupVectorPoints(e, child)
	for t, m := range steps {
		for _, gr := range m {
			if isRankedVectorOp(e.Op) {
				emitRankedVector(out, e, gr, t)
				continue
			}
			out.add(gr.ls, t, evalScalarVectorAgg(e.Op, gr.vals))
		}
	}
	return out
}

func groupVectorPoints(e *VectorAgg, child *vec) map[int64]map[string]*vecGroup {
	steps := map[int64]map[string]*vecGroup{}
	for _, s := range child.series {
		gl := model.Labels{}
		if e.Grouping != nil {
			gl = applyGrouping(s.Labels, e.Grouping)
		}
		gk := gl.String()
		for _, p := range s.Points {
			m, ok := steps[p.T]
			if !ok {
				m = map[string]*vecGroup{}
				steps[p.T] = m
			}
			gr, ok := m[gk]
			if !ok {
				gr = &vecGroup{ls: gl}
				m[gk] = gr
			}
			gr.vals = append(gr.vals, p.V)
			gr.mem = append(gr.mem, s)
		}
	}
	return steps
}

func isRankedVectorOp(op string) bool {
	return op == "topk" || op == "bottomk" || op == "sort" || op == "sort_desc"
}

func emitRankedVector(out *vec, e *VectorAgg, gr *vecGroup, t int64) {
	type el struct {
		s *promql.Series
		v float64
	}
	els := make([]el, len(gr.vals))
	for i := range gr.vals {
		els[i] = el{gr.mem[i], gr.vals[i]}
	}
	desc := e.Op == "topk" || e.Op == "sort_desc"
	sort.SliceStable(els, func(i, j int) bool {
		if desc {
			return els[i].v > els[j].v
		}
		return els[i].v < els[j].v
	})
	k := len(els)
	if e.HasParam && int(e.Param) < k {
		k = int(e.Param)
	}
	for _, x := range els[:k] {
		out.add(x.s.Labels, t, x.v)
	}
}

func evalScalarVectorAgg(op string, vals []float64) float64 {
	var v float64
	n := float64(len(vals))
	switch op {
	case "sum", "avg":
		for _, x := range vals {
			v += x
		}
		if op == "avg" {
			v /= n
		}
	case "count":
		v = n
	case "min":
		v = math.Inf(1)
		for _, x := range vals {
			v = math.Min(v, x)
		}
	case "max":
		v = math.Inf(-1)
		for _, x := range vals {
			v = math.Max(v, x)
		}
	case "stddev", "stdvar":
		mean := 0.0
		for _, x := range vals {
			mean += x
		}
		mean /= n
		for _, x := range vals {
			v += (x - mean) * (x - mean)
		}
		v /= n
		if op == "stddev" {
			v = math.Sqrt(v)
		}
	}
	return v
}

func arith(op string, a, b float64) (float64, bool, bool) {
	switch op {
	case "+":
		return a + b, true, false
	case "-":
		return a - b, true, false
	case "*":
		return a * b, true, false
	case "/":
		return a / b, true, false
	case "%":
		return math.Mod(a, b), true, false
	case "^":
		return math.Pow(a, b), true, false
	}
	var r bool
	switch op {
	case "==":
		r = a == b
	case "!=":
		r = a != b
	case ">":
		r = a > b
	case ">=":
		r = a >= b
	case "<":
		r = a < b
	case "<=":
		r = a <= b
	default:
		return 0, false, false
	}
	return 0, r, true
}

func binOp(e *BinOp, l, r *vec, _ grid) (*vec, error) {
	switch e.Op {
	case "and", "or", "unless":
		return evalSetBinOp(e.Op, l, r)
	}
	if l.scalar && r.scalar {
		return evalScalarBinOp(e.Op, l, r), nil
	}
	return evalVectorBinOp(e, l, r), nil
}

func vecHasPoint(v *vec, k string, t int64) bool {
	s, ok := v.series[k]
	if !ok {
		return false
	}
	for _, p := range s.Points {
		if p.T == t {
			return true
		}
	}
	return false
}

func evalSetBinOp(op string, l, r *vec) (*vec, error) {
	if l.scalar || r.scalar {
		return nil, bad(fmt.Errorf("set operator %s not allowed with scalars", op))
	}
	out := newVec()
	for k, s := range l.series {
		for _, p := range s.Points {
			in := vecHasPoint(r, k, p.T)
			if (op == "and" && in) || op == "or" || (op == "unless" && !in) {
				out.add(s.Labels, p.T, p.V)
			}
		}
	}
	if op == "or" {
		for k, s := range r.series {
			for _, p := range s.Points {
				if !vecHasPoint(l, k, p.T) {
					out.add(s.Labels, p.T, p.V)
				}
			}
		}
	}
	return out, nil
}

func evalScalarBinOp(op string, l, r *vec) *vec {
	out := &vec{scalar: true}
	for i := range l.sc {
		v, keep, cmp := arith(op, l.sc[i].V, r.sc[i].V)
		if cmp {
			v = 0
			if keep {
				v = 1
			}
		}
		out.sc = append(out.sc, promql.Point{T: l.sc[i].T, V: v})
	}
	return out
}

func applyBinOp(out *vec, e *BinOp, ls model.Labels, t int64, a, b, vecVal float64) {
	v, keep, cmp := arith(e.Op, a, b)
	if cmp {
		switch {
		case e.ReturnBool:
			v = 0
			if keep {
				v = 1
			}
		case !keep:
			return
		default:
			v = vecVal
		}
	}
	out.add(ls, t, v)
}

func scalarAtMap(v *vec) map[int64]float64 {
	m := make(map[int64]float64, len(v.sc))
	for _, p := range v.sc {
		m[p.T] = p.V
	}
	return m
}

func evalVectorBinOp(e *BinOp, l, r *vec) *vec {
	out := newVec()
	switch {
	case r.scalar:
		sc := scalarAtMap(r)
		for _, s := range l.series {
			for _, p := range s.Points {
				applyBinOp(out, e, s.Labels, p.T, p.V, sc[p.T], p.V)
			}
		}
	case l.scalar:
		sc := scalarAtMap(l)
		for _, s := range r.series {
			for _, p := range s.Points {
				applyBinOp(out, e, s.Labels, p.T, sc[p.T], p.V, p.V)
			}
		}
	default:
		for k, ls := range l.series {
			rs, ok := r.series[k]
			if !ok {
				continue
			}
			rv := make(map[int64]float64, len(rs.Points))
			for _, p := range rs.Points {
				rv[p.T] = p.V
			}
			for _, p := range ls.Points {
				if b, ok := rv[p.T]; ok {
					applyBinOp(out, e, ls.Labels, p.T, p.V, b, p.V)
				}
			}
		}
	}
	return out
}

func labelReplace(e *LabelReplace, in *vec) (*vec, error) {
	re, err := regexp.Compile("^(?s:" + e.Pattern + ")$")
	if err != nil {
		return nil, bad(fmt.Errorf("invalid regular expression in label_replace(): %s", e.Pattern))
	}
	out := newVec()
	for _, s := range in.series {
		m := s.Labels.Map()
		src := m[e.Src]
		if idx := re.FindStringSubmatchIndex(src); idx != nil {
			res := string(re.ExpandString(nil, e.Repl, src, idx))
			if res == "" {
				delete(m, e.Dst)
			} else {
				m[e.Dst] = res
			}
		}
		ls := model.FromMap(m)
		for _, p := range s.Points {
			out.add(ls, p.T, p.V)
		}
	}
	return out, nil
}

// ---- label / series metadata ----
