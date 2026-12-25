package logql

// Metadata queries: label names and values, series, index stats and volume.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"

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

// selectorMatchers returns the stream matchers of a selector; none when it is
// empty.
func selectorMatchers(selector string) ([]*labels.Matcher, error) {
	if strings.TrimSpace(selector) == "" {
		return nil, nil
	}
	ex, err := Parse(selector)
	if err != nil {
		return nil, bad(err)
	}
	switch x := ex.(type) {
	case *LogExpr:
		return x.Matchers, nil
	case *RangeAgg:
		return x.Log.Matchers, nil
	}
	return nil, bad(fmt.Errorf("expected a stream selector"))
}

func (e *Engine) selectorWhere(tenant string, selector string, start, end time.Time) (sqlb.SQL, error) {
	ms, err := selectorMatchers(selector)
	if err != nil {
		return sqlb.SQL{}, err
	}
	conds := []sqlb.SQL{sqlb.Fmt("tenant_id = %s", q(tenant)), sqlb.Fmt("ts >= %s AND ts <= %s", tsNs(start.UnixNano()), tsNs(end.UnixNano()))}
	for _, m := range ms {
		conds = append(conds, matcherSQL(m))
	}
	return sqlb.Join(conds, " AND "), nil
}

// matchStreams returns the labels of the tenant's streams that have a line
// in [start, end] and match any of the selectors.
func (e *Engine) matchStreams(ctx context.Context, tenant string, selectors []string, start, end time.Time) ([]model.Labels, error) {
	sets := make([][]*labels.Matcher, len(selectors))
	for i, sel := range selectors {
		ms, err := selectorMatchers(sel)
		if err != nil {
			return nil, err
		}
		sets[i] = ms
	}
	var out []model.Labels
	err := e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		all, err := e.streams(ctx, sn, tenant, start, end)
		for _, ls := range all {
			if slices.ContainsFunc(sets, func(ms []*labels.Matcher) bool { return matchAll(ms, ls) }) {
				out = append(out, ls)
			}
		}
		return err
	})
	return out, err
}

func (e *Engine) LabelNames(ctx context.Context, tenant, selector string, start, end time.Time) ([]string, error) {
	streams, err := e.matchStreams(ctx, tenant, []string{selector}, start, end)
	if err != nil {
		return nil, err
	}
	names := map[string]struct{}{}
	for _, ls := range streams {
		for _, l := range ls {
			names[l.Name] = struct{}{}
		}
	}
	return sortedKeys(names), nil
}

func (e *Engine) LabelValues(ctx context.Context, tenant, name, selector string, start, end time.Time) ([]string, error) {
	streams, err := e.matchStreams(ctx, tenant, []string{selector}, start, end)
	if err != nil {
		return nil, err
	}
	values := map[string]struct{}{}
	for _, ls := range streams {
		if v := ls.Get(name); v != "" { // stored labels are never empty
			values[v] = struct{}{}
		}
	}
	return sortedKeys(values), nil
}

// sortedKeys returns the keys in byte order; never nil, so the API answers
// an empty result as [].
func sortedKeys(m map[string]struct{}) []string {
	out := slices.AppendSeq(make([]string, 0, len(m)), maps.Keys(m))
	slices.Sort(out)
	return out
}

func (e *Engine) Series(ctx context.Context, tenant string, selectors []string, start, end time.Time) ([]model.Labels, error) {
	if len(selectors) == 0 {
		selectors = []string{""}
	}
	out, err := e.matchStreams(ctx, tenant, selectors, start, end)
	slices.SortFunc(out, func(a, b model.Labels) int { return strings.Compare(a.String(), b.String()) })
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
			sn.From(ctx, store.Logs, "tenant_id", "ts", "stream_id", "labels", "body"), w).String()).Scan(&st.Streams, &st.Entries, &st.Bytes)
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
			groupExpr(gr, sqlb.Fmt("labels")), sn.From(ctx, store.Logs, "tenant_id", "ts", "stream_id", "labels", "body"), w, sqlb.Int(max(limit, 1)))
		rows, err := e.st.Query(ctx, query)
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
