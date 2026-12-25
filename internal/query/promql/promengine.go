package promql

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	prommodel "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	promqlref "github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// inMemoryHistogramQuery is the conservative cache check: with a histogram
// metric present for the tenant, a query whose selectors touch it must not
// use the SQL results cache. It does not refresh the index (the query path
// does that before routing).
func (e *Engine) inMemoryHistogramQuery(tenant, q string) bool {
	names := e.st.HistogramMetricNamesInMemory(tenant)
	if len(names) == 0 {
		return false
	}
	expr, err := e.Parse(q)
	if err != nil {
		return false // exec reports the parse error
	}
	return touchesHistogram(expr, names)
}

// touchesHistogram reports whether any selector of expr can match one of the
// tenant's histogram metric names. Non-name matchers are not evaluated here;
// the answer is therefore a superset, which is safe for routing.
func touchesHistogram(expr parser.Expr, names []string) bool {
	if len(names) == 0 {
		return false
	}
	found := false
	parser.Inspect(expr, func(node parser.Node, _ []parser.Node) error {
		if found {
			return nil
		}
		var matchers []*labels.Matcher
		switch n := node.(type) {
		case *parser.VectorSelector:
			matchers = n.LabelMatchers
		case *parser.MatrixSelector:
			if vs, ok := n.VectorSelector.(*parser.VectorSelector); ok {
				matchers = vs.LabelMatchers
			}
		}
		if matchers == nil {
			return nil
		}
		var nameMatchers []*labels.Matcher
		for _, m := range matchers {
			if m.Name == prommodel.MetricNameLabel {
				nameMatchers = append(nameMatchers, m)
			}
		}
		for _, name := range names {
			matches := true
			for _, m := range nameMatchers {
				if !m.Matches(name) {
					matches = false
					break
				}
			}
			if matches {
				found = true
				break
			}
		}
		return nil
	})
	return found
}

// execProm evaluates one query with Prometheus' engine over the pinned
// snapshot (D2).
func (e *Engine) execProm(ctx context.Context, sn *store.Snapshot, tenant, query string, start, end, step int64, instant bool) (*Result, error) {
	qy := storeQueryable{sn: sn, tenant: tenant}
	opts := promqlref.NewPrometheusQueryOpts(false, e.opts.Lookback, nil)
	var (
		qry promqlref.Query
		err error
	)
	if instant {
		qry, err = e.prom.NewInstantQuery(ctx, qy, opts, query, time.UnixMilli(start))
	} else {
		qry, err = e.prom.NewRangeQuery(ctx, qy, opts, query,
			time.UnixMilli(start), time.UnixMilli(end), time.Duration(step)*time.Millisecond)
	}
	if err != nil {
		return nil, promErr(ctx, err)
	}
	// Close hands the result's point slices and histograms back to the
	// engine's pools, where other queries reuse them: convert (and copy the
	// histograms) first.
	r := qry.Exec(ctx)
	defer qry.Close()
	if r.Err != nil {
		return nil, promErr(ctx, r.Err)
	}
	res, err := convertPromValue(r.Value)
	if err != nil {
		return nil, &QueryError{ErrExecution, err}
	}
	return res, nil
}

func promErr(ctx context.Context, err error) error {
	var timeout promqlref.ErrQueryTimeout
	var canceled promqlref.ErrQueryCanceled
	if errors.As(err, &timeout) || errors.As(err, &canceled) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return &QueryError{ErrTimeout, err}
	}
	return &QueryError{ErrExecution, err}
}

func convertPromValue(v parser.Value) (*Result, error) {
	switch x := v.(type) {
	case promqlref.Vector:
		res := &Result{Type: TypeVector}
		for _, s := range x {
			ser := Series{Labels: fromPromLabels(s.Metric)}
			if s.H != nil {
				ser.Histograms = []HistogramPoint{{T: s.T, H: s.H.Copy()}}
			} else {
				ser.Points = []Point{{T: s.T, V: s.F}}
			}
			res.Series = append(res.Series, ser)
		}
		return res, nil
	case promqlref.Matrix:
		res := &Result{Type: TypeMatrix}
		for _, s := range x {
			ser := Series{Labels: fromPromLabels(s.Metric)}
			for _, p := range s.Floats {
				ser.Points = append(ser.Points, Point{T: p.T, V: p.F})
			}
			for _, p := range s.Histograms {
				ser.Histograms = append(ser.Histograms, HistogramPoint{T: p.T, H: p.H.Copy()})
			}
			res.Series = append(res.Series, ser)
		}
		sort.Slice(res.Series, func(i, j int) bool { return res.Series[i].Labels.String() < res.Series[j].Labels.String() })
		return res, nil
	case promqlref.Scalar:
		return &Result{Type: TypeScalar, Scalar: Point{T: x.T, V: x.V}}, nil
	case promqlref.String:
		return &Result{Type: TypeString, String: x.V, Scalar: Point{T: x.T}}, nil
	default:
		return nil, fmt.Errorf("unexpected Prometheus result type %T", v)
	}
}

func fromPromLabels(ls labels.Labels) model.Labels {
	out := make(model.Labels, 0, ls.Len())
	ls.Range(func(l labels.Label) {
		out = append(out, model.Label{Name: l.Name, Value: l.Value})
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
