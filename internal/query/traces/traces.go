// Package traces queries spans stored in the lake.
package traces

import (
	"context"
	"database/sql"
	"sort"
	"strings"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

type Span struct {
	TraceID, SpanID, ParentSpanID, TraceState string
	Service, Name, Kind                       string
	StartNs, DurationNs                       int64
	StatusCode, StatusMessage                 string
	ScopeName, ScopeVersion                   string
	Resource, Attrs                           model.Labels
	EventsJSON, LinksJSON                     string
}

type Trace struct {
	TraceID string
	Spans   []Span
}

type Engine struct {
	st      *store.Store
	timeout time.Duration
	idWin   time.Duration
}

func NewEngine(st *store.Store, timeout, idLookupWindow time.Duration) *Engine {
	return &Engine{st: st, timeout: timeout, idWin: idLookupWindow}
}

func q(s string) sqlb.SQL { return sqlb.Str(s) }

func ts(t time.Time) sqlb.SQL {
	return sqlb.Fmt("TIMESTAMP_NS %s", sqlb.Str(t.UTC().Format("2006-01-02 15:04:05.000000000")))
}

func (e *Engine) run(ctx context.Context, fn func(ctx context.Context, sn *store.Snapshot) error) error {
	if e.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.timeout)
		defer cancel()
	}
	sn, err := e.st.Acquire(ctx, store.SignalTraces)
	if err != nil {
		return err
	}
	defer sn.Release()
	return fn(ctx, sn)
}

func (e *Engine) strings(ctx context.Context, query sqlb.SQL) ([]string, error) {
	rows, err := e.st.Query(ctx, query)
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

// Services lists service names with spans in [start, end].
func (e *Engine) Services(ctx context.Context, tenant string, start, end time.Time) ([]string, error) {
	var out []string
	err := e.run(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		var err error
		out, err = e.strings(ctx, sqlb.Fmt("SELECT DISTINCT service_name FROM %s WHERE tenant_id = %s AND start_ts BETWEEN %s AND %s ORDER BY 1",
			sn.From(ctx, store.Spans), q(tenant), ts(start), ts(end)))
		return err
	})
	return out, err
}

type Operation struct {
	Name string `json:"name"`
	Kind string `json:"spanKind"`
}

func (e *Engine) Operations(ctx context.Context, tenant, service, kind string, start, end time.Time) ([]Operation, error) {
	out := []Operation{}
	err := e.run(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		cond := sqlb.Fmt("tenant_id = %s AND service_name = %s AND start_ts BETWEEN %s AND %s", q(tenant), q(service), ts(start), ts(end))
		if kind != "" {
			cond = sqlb.Fmt("%s AND kind = %s", cond, q(kind))
		}
		rows, err := e.st.Query(ctx, sqlb.Fmt("SELECT DISTINCT name, kind FROM %s WHERE %s ORDER BY 1, 2", sn.From(ctx, store.Spans), cond))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var o Operation
			if err := rows.Scan(&o.Name, &o.Kind); err != nil {
				return err
			}
			out = append(out, o)
		}
		return rows.Err()
	})
	return out, err
}

type FindParams struct {
	Service, Operation       string
	Tags                     map[string]string
	MinDuration, MaxDuration time.Duration
	Start, End               time.Time
	Limit                    int
}

// Jaeger searches span tags, process tags and log fields (OTLP event attributes).
func tagCond(k, v string) (cond sqlb.SQL, cols []string) {
	switch k {
	case "error":
		if v == "true" {
			return sqlb.Fmt("status_code = 'error'"), []string{"status_code"}
		}
		return sqlb.Fmt("status_code <> 'error'"), []string{"status_code"}
	case "span.kind":
		return sqlb.Fmt("kind = %s", q(v)), []string{"kind"}
	case "otel.status_code":
		return sqlb.Fmt("upper(status_code) = %s", q(strings.ToUpper(v))), []string{"status_code"}
	case "otel.status_description":
		return sqlb.Fmt("status_message = %s", q(v)), []string{"status_message"}
	case "otel.scope.name", "otel.library.name":
		return sqlb.Fmt("scope_name = %s", q(v)), []string{"scope_name"}
	case "service.name":
		return sqlb.Fmt("service_name = %s", q(v)), []string{"service_name"}
	}
	kq, vq := q(k), q(v)
	return sqlb.Fmt(`(attrs[%s] = %s OR resource_attrs[%s] = %s
		OR json_contains(nullif(events, ''), json_object('attributes', json_object(%s, %s))))`, kq, vq, kq, vq, kq, vq), []string{"attrs", "resource_attrs", "events"}
}

var spanCols = sqlb.Fmt(`trace_id, span_id, coalesce(parent_span_id, ''), coalesce(trace_state, ''), service_name, name, kind,
	epoch_ns(start_ts), duration_ns, coalesce(status_code, ''), coalesce(status_message, ''), coalesce(scope_name, ''), coalesce(scope_version, ''),
	map_keys(resource_attrs), map_values(resource_attrs), map_keys(attrs), map_values(attrs), coalesce(events, ''), coalesce(links, '')`)

func scanLabels(ks, vs []any) model.Labels {
	ls := make(model.Labels, 0, len(ks))
	for i := range ks {
		k, _ := ks[i].(string)
		v, _ := vs[i].(string)
		ls = append(ls, model.Label{Name: k, Value: v})
	}
	return ls
}

func (e *Engine) loadSpans(ctx context.Context, query sqlb.SQL) ([]Trace, error) {
	rows, err := e.st.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	idx := map[string]int{}
	var out []Trace
	seen := map[[2]string]bool{}
	for rows.Next() {
		var s Span
		var rk, rv, ak, av []any
		var dur sql.NullInt64
		if err := rows.Scan(&s.TraceID, &s.SpanID, &s.ParentSpanID, &s.TraceState, &s.Service, &s.Name, &s.Kind,
			&s.StartNs, &dur, &s.StatusCode, &s.StatusMessage, &s.ScopeName, &s.ScopeVersion, &rk, &rv, &ak, &av, &s.EventsJSON, &s.LinksJSON); err != nil {
			return nil, err
		}
		key := [2]string{s.TraceID, s.SpanID}
		if seen[key] {
			continue // a span re-sent by a retrying client
		}
		seen[key] = true
		s.DurationNs = dur.Int64
		s.Resource = scanLabels(rk, rv)
		s.Attrs = scanLabels(ak, av)
		i, ok := idx[s.TraceID]
		if !ok {
			i = len(out)
			idx[s.TraceID] = i
			out = append(out, Trace{TraceID: s.TraceID})
		}
		out[i].Spans = append(out[i].Spans, s)
	}
	for i := range out {
		sort.Slice(out[i].Spans, func(a, b int) bool { return out[i].Spans[a].StartNs < out[i].Spans[b].StartNs })
	}
	return out, rows.Err()
}

// Find returns the most recent traces with at least one span matching p.
func (e *Engine) Find(ctx context.Context, tenant string, p FindParams) ([]Trace, error) {
	var out []Trace
	err := e.run(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		conds := []sqlb.SQL{sqlb.Fmt("tenant_id = %s", q(tenant)), sqlb.Fmt("start_ts BETWEEN %s AND %s", ts(p.Start), ts(p.End))}
		cols := []string{"tenant_id", "trace_id", "start_ts", "service_name", "name", "duration_ns"} // read by the first scan
		if p.Service != "" {
			conds = append(conds, sqlb.Fmt("service_name = %s", q(p.Service)))
		}
		if p.Operation != "" {
			conds = append(conds, sqlb.Fmt("name = %s", q(p.Operation)))
		}
		if p.MinDuration > 0 {
			conds = append(conds, sqlb.Fmt("duration_ns >= %s", sqlb.Int(p.MinDuration.Nanoseconds())))
		}
		if p.MaxDuration > 0 {
			conds = append(conds, sqlb.Fmt("duration_ns <= %s", sqlb.Int(p.MaxDuration.Nanoseconds())))
		}
		keys := make([]string, 0, len(p.Tags))
		for k := range p.Tags {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			cond, read := tagCond(k, p.Tags[k])
			conds, cols = append(conds, cond), append(cols, read...)
		}
		limit := p.Limit
		if limit <= 0 {
			limit = 20
		}
		// Both uses below keep start_ts >= p.Start.
		since, filter := p.Start.UnixNano(), store.RemoteFilter{Tenant: tenant}
		match := sn.FromSince(ctx, store.Spans, since, filter, cols...)
		from := sn.FromSince(ctx, store.Spans, since, filter)
		query := sqlb.Fmt(`WITH ids AS (SELECT trace_id, max(start_ts) AS last FROM %s WHERE %s GROUP BY trace_id ORDER BY last DESC LIMIT %s)
			SELECT %s FROM %s WHERE tenant_id = %s AND trace_id IN (SELECT trace_id FROM ids) AND start_ts BETWEEN %s AND %s`,
			match, sqlb.Join(conds, " AND "), sqlb.Int(limit), spanCols, from, q(tenant),
			ts(p.Start.Add(-time.Hour)), ts(p.End.Add(time.Hour)))
		var err error
		out, err = e.loadSpans(ctx, query)
		if err != nil {
			return err
		}
		// Most recent first.
		sort.Slice(out, func(i, j int) bool { return lastStart(out[i]) > lastStart(out[j]) })
		return nil
	})
	return out, err
}

func lastStart(t Trace) int64 {
	var m int64
	for i := range t.Spans {
		if s := t.Spans[i].StartNs; s > m {
			m = s
		}
	}
	return m
}

// Get loads one trace. Zero start/end search the configured lookup window.
func (e *Engine) Get(ctx context.Context, tenant, traceID string, start, end time.Time) (*Trace, error) {
	if end.IsZero() {
		end = time.Now().Add(time.Hour)
	}
	if start.IsZero() {
		start = end.Add(-e.idWin - time.Hour)
	}
	var out []Trace
	err := e.run(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		var err error
		out, err = e.loadSpans(ctx, sqlb.Fmt("SELECT %s FROM %s WHERE tenant_id = %s AND trace_id = %s AND start_ts BETWEEN %s AND %s",
			spanCols, sn.From(ctx, store.Spans), q(tenant), q(traceID), ts(start), ts(end)))
		return err
	})
	if err != nil || len(out) == 0 {
		return nil, err
	}
	return &out[0], nil
}

type Dependency struct {
	Parent    string `json:"parent"`
	Child     string `json:"child"`
	CallCount int64  `json:"callCount"`
}

// Dependencies derives the service graph from parent/child spans.
func (e *Engine) Dependencies(ctx context.Context, tenant string, start, end time.Time) ([]Dependency, error) {
	out := []Dependency{}
	err := e.run(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		from := sn.From(ctx, store.Spans)
		cond := sqlb.Fmt("tenant_id = %s AND start_ts BETWEEN %s AND %s", q(tenant), ts(start), ts(end))
		rows, err := e.st.Query(ctx, sqlb.Fmt(`
			WITH s AS (SELECT trace_id, span_id, parent_span_id, service_name FROM %s WHERE %s)
			SELECT p.service_name, c.service_name, count(*) FROM s c JOIN s p ON c.trace_id = p.trace_id AND c.parent_span_id = p.span_id
			WHERE p.service_name <> c.service_name GROUP BY 1, 2 ORDER BY 1, 2`, from, cond))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var d Dependency
			if err := rows.Scan(&d.Parent, &d.Child, &d.CallCount); err != nil {
				return err
			}
			out = append(out, d)
		}
		return rows.Err()
	})
	return out, err
}
