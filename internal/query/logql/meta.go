package logql

// Metadata queries: label names and values, series, index stats and volume.

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

func (e *Engine) withSnapshot(ctx context.Context, fn func(ctx context.Context, sn *store.Snapshot) error) error {
	if e.opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.opts.Timeout)
		defer cancel()
	}
	sn, err := e.st.Acquire(ctx, store.SignalLogs)
	if err != nil {
		return err
	}
	defer sn.Release()
	return fn(ctx, sn)
}

func (e *Engine) selectorWhere(tenant string, selector string, start, end time.Time) (sqlb.SQL, error) {
	conds := []sqlb.SQL{sqlb.Fmt("tenant_id = %s", q(tenant)), sqlb.Fmt("ts >= %s AND ts <= %s", tsNs(start.UnixNano()), tsNs(end.UnixNano()))}
	if strings.TrimSpace(selector) != "" {
		ex, err := Parse(selector)
		if err != nil {
			return sqlb.SQL{}, bad(err)
		}
		var le *LogExpr
		switch x := ex.(type) {
		case *LogExpr:
			le = x
		case *RangeAgg:
			le = x.Log
		default:
			return sqlb.SQL{}, bad(fmt.Errorf("expected a stream selector"))
		}
		for _, m := range le.Matchers {
			conds = append(conds, matcherSQL(m))
		}
	}
	return sqlb.Join(conds, " AND "), nil
}

func (e *Engine) strs(ctx context.Context, query sqlb.SQL) ([]string, error) {
	rows, err := e.st.DB.QueryContext(ctx, query.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (e *Engine) LabelNames(ctx context.Context, tenant, selector string, start, end time.Time) ([]string, error) {
	var out []string
	err := e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		w, err := e.selectorWhere(tenant, selector, start, end)
		if err != nil {
			return err
		}
		out, err = e.strs(ctx, sqlb.Fmt("SELECT DISTINCT unnest(map_keys(labels)) AS n FROM (SELECT DISTINCT labels FROM %s WHERE %s) ORDER BY n", sn.From(store.Logs), w))
		return err
	})
	return out, err
}

func (e *Engine) LabelValues(ctx context.Context, tenant, name, selector string, start, end time.Time) ([]string, error) {
	var out []string
	err := e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		w, err := e.selectorWhere(tenant, selector, start, end)
		if err != nil {
			return err
		}
		out, err = e.strs(ctx, sqlb.Fmt("SELECT DISTINCT labels[%s] AS v FROM %s WHERE %s AND labels[%s] IS NOT NULL ORDER BY v",
			q(name), sn.From(store.Logs), w, q(name)))
		return err
	})
	return out, err
}

func (e *Engine) Series(ctx context.Context, tenant string, selectors []string, start, end time.Time) ([]model.Labels, error) {
	var out []model.Labels
	err := e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		if len(selectors) == 0 {
			selectors = []string{""}
		}
		seen := map[string]bool{}
		for _, sel := range selectors {
			w, err := e.selectorWhere(tenant, sel, start, end)
			if err != nil {
				return err
			}
			rows, err := e.st.DB.QueryContext(ctx, sqlb.Fmt("SELECT DISTINCT map_keys(labels), map_values(labels) FROM %s WHERE %s", sn.From(store.Logs), w).String())
			if err != nil {
				return err
			}
			for rows.Next() {
				var ks, vs []any
				if err := rows.Scan(&ks, &vs); err != nil {
					rows.Close()
					return err
				}
				m := map[string]string{}
				toLabels(ks, vs, m)
				ls := model.FromMap(m)
				if !seen[ls.String()] {
					seen[ls.String()] = true
					out = append(out, ls)
				}
			}
			rows.Close()
		}
		sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
		return nil
	})
	return out, err
}

type IndexStats struct {
	Streams int64 `json:"streams"`
	Chunks  int64 `json:"chunks"`
	Entries int64 `json:"entries"`
	Bytes   int64 `json:"bytes"`
}

func (e *Engine) Stats(ctx context.Context, tenant, selector string, start, end time.Time) (IndexStats, error) {
	var st IndexStats
	err := e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		w, err := e.selectorWhere(tenant, selector, start, end)
		if err != nil {
			return err
		}
		return e.st.DB.QueryRowContext(ctx, sqlb.Fmt("SELECT count(DISTINCT stream_id), count(*), coalesce(sum(strlen(body)), 0) FROM %s WHERE %s",
			sn.From(store.Logs), w).String()).Scan(&st.Streams, &st.Entries, &st.Bytes)
	})
	st.Chunks = st.Streams
	return st, err
}

// Volume reports per-group line counts and bytes (Grafana logs volume / drilldown).
func (e *Engine) Volume(ctx context.Context, tenant, selector string, start, end time.Time, targetLabels []string, limit int) ([]promql.Series, error) {
	var out []promql.Series
	err := e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		w, err := e.selectorWhere(tenant, selector, start, end)
		if err != nil {
			return err
		}
		gr := &Grouping{Labels: targetLabels}
		if len(targetLabels) == 0 {
			gr = nil
		}
		query := sqlb.Fmt("SELECT map_keys(g), map_values(g), sum(strlen(body))::DOUBLE AS b FROM (SELECT %s AS g, body FROM %s WHERE %s) GROUP BY g ORDER BY b DESC LIMIT %s",
			groupExpr(gr, sqlb.Fmt("labels")), sn.From(store.Logs), w, sqlb.Int(max(limit, 1)))
		rows, err := e.st.DB.QueryContext(ctx, query.String())
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var ks, vs []any
			var b float64
			if err := rows.Scan(&ks, &vs, &b); err != nil {
				return err
			}
			m := map[string]string{}
			toLabels(ks, vs, m)
			out = append(out, promql.Series{Labels: model.FromMap(m), Points: []promql.Point{{T: end.UnixMilli(), V: b}}})
		}
		return rows.Err()
	})
	return out, err
}
