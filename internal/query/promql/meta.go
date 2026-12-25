package promql

import (
	"context"
	"time"

	prommodel "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

// ParseMatchers parses match[] selectors.
func (e *Engine) ParseMatchers(ms []string) ([][]*labels.Matcher, error) {
	out, err := e.parser.ParseMetricSelectors(ms)
	if err != nil {
		return nil, badData(err)
	}
	return out, nil
}

func seriesWhere(tenant string, sets [][]*labels.Matcher, start, end time.Time) sqlb.SQL {
	conds := []sqlb.SQL{
		sqlb.Fmt("tenant_id = %s", strLit(tenant)),
		sqlb.Fmt("day BETWEEN %s AND %s", dateLit(start.UnixMilli()), dateLit(end.UnixMilli())),
	}
	var ors []sqlb.SQL
	for _, set := range sets {
		var ands []sqlb.SQL
		for _, m := range set {
			col := sqlb.Fmt("prom_get(labels, %s)", strLit(m.Name))
			if m.Name == prommodel.MetricNameLabel {
				col = sqlb.Fmt("metric_name")
			}
			ands = append(ands, matcherSQL(m, col))
		}
		if len(ands) > 0 {
			ors = append(ors, sqlb.Fmt("(%s)", sqlb.Join(ands, " AND ")))
		}
	}
	if len(ors) > 0 {
		conds = append(conds, sqlb.Fmt("(%s)", sqlb.Join(ors, " OR ")))
	}
	return sqlb.Join(conds, " AND ")
}

// withLimit appends LIMIT n when n > 0.
func withLimit(q sqlb.SQL, n int) sqlb.SQL {
	if n > 0 {
		return sqlb.Fmt("%s LIMIT %s", q, sqlb.Int(n))
	}
	return q
}

func (e *Engine) withSnapshot(ctx context.Context, fn func(sn *store.Snapshot) error) error {
	if e.opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.opts.Timeout)
		defer cancel()
	}
	sn, err := e.st.Acquire(ctx, store.SignalMetrics)
	if err != nil {
		return &QueryError{ErrExecution, err}
	}
	defer sn.Release()
	return fn(sn)
}

// Series returns label sets matching any of the selector sets.
func (e *Engine) Series(ctx context.Context, tenant string, sets [][]*labels.Matcher, start, end time.Time, limit int) ([]model.Labels, error) {
	var out []model.Labels
	err := e.withSnapshot(ctx, func(sn *store.Snapshot) error {
		q := withLimit(sqlb.Fmt("SELECT map_keys(labels), map_values(labels) FROM (SELECT any_value(labels) AS labels FROM %s WHERE %s GROUP BY series_id) ORDER BY labels",
			sn.From(ctx, store.MetricsSeries), seriesWhere(tenant, sets, start, end)), limit)
		rows, err := e.st.Query(ctx, q)
		if err != nil {
			return execErr(ctx, err)
		}
		defer rows.Close()
		for rows.Next() {
			var ks, vs []any
			if err := rows.Scan(&ks, &vs); err != nil {
				return execErr(ctx, err)
			}
			ls := make(model.Labels, len(ks))
			for i := range ks {
				ls[i] = model.Label{Name: ks[i].(string), Value: vs[i].(string)}
			}
			out = append(out, ls)
		}
		return rows.Err()
	})
	return out, err
}

func (e *Engine) strings(ctx context.Context, q sqlb.SQL) ([]string, error) {
	rows, err := e.st.Query(ctx, q)
	if err != nil {
		return nil, execErr(ctx, err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, execErr(ctx, err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// LabelNames lists label names of matching series.
func (e *Engine) LabelNames(ctx context.Context, tenant string, sets [][]*labels.Matcher, start, end time.Time, limit int) ([]string, error) {
	var out []string
	err := e.withSnapshot(ctx, func(sn *store.Snapshot) error {
		q := withLimit(sqlb.Fmt("SELECT DISTINCT unnest(map_keys(labels)) AS n FROM %s WHERE %s ORDER BY n",
			sn.From(ctx, store.MetricsSeries), seriesWhere(tenant, sets, start, end)), limit)
		var err error
		out, err = e.strings(ctx, q)
		return err
	})
	return out, err
}

// LabelValues lists values of one label among matching series.
func (e *Engine) LabelValues(ctx context.Context, tenant, name string, sets [][]*labels.Matcher, start, end time.Time, limit int) ([]string, error) {
	var out []string
	err := e.withSnapshot(ctx, func(sn *store.Snapshot) error {
		col := sqlb.Fmt("labels[%s]", strLit(name))
		if name == prommodel.MetricNameLabel {
			col = sqlb.Fmt("metric_name")
		}
		q := withLimit(sqlb.Fmt("SELECT DISTINCT %s AS v FROM %s WHERE %s AND %s IS NOT NULL ORDER BY v",
			col, sn.From(ctx, store.MetricsSeries), seriesWhere(tenant, sets, start, end), col), limit)
		var err error
		out, err = e.strings(ctx, q)
		return err
	})
	return out, err
}

type Metadata struct {
	Type string `json:"type"`
	Help string `json:"help"`
	Unit string `json:"unit"`
}

// Metadata returns metric metadata, optionally for a single metric.
func (e *Engine) Metadata(ctx context.Context, tenant, metric string, limit int) (map[string][]Metadata, error) {
	out := map[string][]Metadata{}
	err := e.withSnapshot(ctx, func(sn *store.Snapshot) error {
		cond := sqlb.Fmt("tenant_id = %s", strLit(tenant))
		if metric != "" {
			cond = sqlb.Fmt("%s AND metric_name = %s", cond, strLit(metric))
		}
		q := sqlb.Fmt("SELECT DISTINCT metric_name, coalesce(type,''), coalesce(help,''), coalesce(unit,'') FROM %s WHERE %s ORDER BY 1",
			sn.From(ctx, store.MetricsMetadata), cond)
		rows, err := e.st.Query(ctx, q)
		if err != nil {
			return execErr(ctx, err)
		}
		defer rows.Close()
		for rows.Next() {
			var n string
			var m Metadata
			if err := rows.Scan(&n, &m.Type, &m.Help, &m.Unit); err != nil {
				return execErr(ctx, err)
			}
			if _, ok := out[n]; !ok && limit > 0 && len(out) >= limit {
				continue
			}
			out[n] = append(out[n], m)
		}
		return rows.Err()
	})
	return out, err
}
