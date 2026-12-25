package logql

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

type Options struct {
	Timeout        time.Duration
	MaxLines       int
	MaxMetricLines int
	MaxQueryLength time.Duration
}

type Engine struct {
	st   *store.Store
	opts Options

	streamLabels streamCache
}

func NewEngine(st *store.Store, o Options) *Engine {
	if o.MaxLines <= 0 {
		o.MaxLines = 5000
	}
	if o.MaxMetricLines <= 0 {
		o.MaxMetricLines = 1_000_000
	}
	return &Engine{st: st, opts: o}
}

var ErrBadQuery = errors.New("bad query")

type BadQueryError struct{ Err error }

func (e *BadQueryError) Error() string { return e.Err.Error() }

func (e *BadQueryError) Unwrap() error { return ErrBadQuery }

func bad(err error) error { return &BadQueryError{err} }

type Entry struct {
	Ts   int64
	Line string
}

type Stream struct {
	Labels  model.Labels
	Entries []Entry
}

const (
	TypeStreams = "streams"
	TypeMatrix  = "matrix"
	TypeVector  = "vector"
	TypeScalar  = "scalar"
)

type Result struct {
	Type    string
	Streams []Stream
	Series  []promql.Series
	Scalar  promql.Point
	Stats   Stats
}

type Stats struct {
	LinesScanned int64
	BytesScanned int64
	Duration     time.Duration
}

type Request struct {
	Query      string
	Start, End time.Time
	Step       time.Duration
	Limit      int
	Forward    bool
	Instant    bool
}

func (e *Engine) Query(ctx context.Context, tenant string, r Request) (*Result, error) {
	expr, err := Parse(r.Query)
	if err != nil {
		return nil, bad(err)
	}
	if e.opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.opts.Timeout)
		defer cancel()
	}
	if e.opts.MaxQueryLength > 0 && r.End.Sub(r.Start) > e.opts.MaxQueryLength {
		return nil, bad(fmt.Errorf("the query time range exceeds the limit (query length: %s, limit: %s)", r.End.Sub(r.Start), e.opts.MaxQueryLength))
	}
	sn, err := e.st.Acquire(ctx, store.SignalLogs)
	if err != nil {
		return nil, err
	}
	defer sn.Release()
	start := time.Now()
	ev := &evaluator{e: e, ctx: ctx, sn: sn, tenant: tenant}
	var res *Result
	if le, ok := expr.(*LogExpr); ok {
		res, err = ev.logQuery(le, r)
	} else {
		res, err = ev.metricQuery(expr, r)
	}
	if err != nil {
		return nil, err
	}
	res.Stats = ev.stats
	res.Stats.Duration = time.Since(start)
	return res, nil
}

type evaluator struct {
	e      *Engine
	ctx    context.Context
	sn     *store.Snapshot
	tenant string
	stats  Stats

	markStream bool // set Line.stream
}

func q(s string) sqlb.SQL { return sqlb.Str(s) }

func tsNs(ns int64) sqlb.SQL {
	return sqlb.Fmt("TIMESTAMP_NS %s", sqlb.Str(time.Unix(0, ns).UTC().Format("2006-01-02 15:04:05.000000000")))
}

func matcherSQL(m *labels.Matcher) sqlb.SQL {
	col := sqlb.Fmt("coalesce(labels[%s], '')", q(m.Name))
	switch m.Type {
	case labels.MatchEqual:
		return sqlb.Fmt("%s = %s", col, q(m.Value))
	case labels.MatchNotEqual:
		return sqlb.Fmt("%s <> %s", col, q(m.Value))
	case labels.MatchRegexp:
		return sqlb.Fmt("regexp_full_match(%s, %s)", col, q("(?s:"+m.Value+")"))
	case labels.MatchNotRegexp:
		return sqlb.Fmt("NOT regexp_full_match(%s, %s)", col, q("(?s:"+m.Value+")"))
	}
	return sqlb.Fmt("true")
}

func lineFilterSQL(lf *LineFilter) sqlb.SQL {
	vals := append([]string{lf.Value}, lf.Or...)
	var parts []sqlb.SQL
	for _, v := range vals {
		switch lf.Op {
		case "|=", "!=":
			parts = append(parts, sqlb.Fmt("contains(body, %s)", q(v)))
		default:
			parts = append(parts, sqlb.Fmt("regexp_matches(body, %s)", q(v)))
		}
	}
	cond := sqlb.Fmt("(%s)", sqlb.Join(parts, " OR "))
	if lf.Op == "!=" || lf.Op == "!~" {
		return sqlb.Fmt("NOT %s", cond)
	}
	return cond
}

// ValidateSelector enforces Loki's rule that a selector must not match everything.
func ValidateSelector(ms []*labels.Matcher) error {
	for _, m := range ms {
		if !m.Matches("") {
			return nil
		}
	}
	return fmt.Errorf("queries require at least one regexp or equality matcher that does not have an empty-compatible value. For instance, app=~\".*\" does not meet this requirement, but app=~\".+\" will")
}

// logCols are the lake columns a LogQL query may read: those of where,
// and what a line or its labels are built from.
var logCols = []string{"tenant_id", "ts", "stream_id", "labels", "attrs", "body"}

func (ev *evaluator) where(le *LogExpr, pushed []*LineFilter, fromNs, toNs int64, endInclusive bool) sqlb.SQL {
	op := sqlb.Fmt("<")
	if endInclusive {
		op = sqlb.Fmt("<=")
	}
	conds := make([]sqlb.SQL, 0, 2+len(le.Matchers)+len(pushed))
	conds = append(conds, sqlb.Fmt("tenant_id = %s", q(ev.tenant)), sqlb.Fmt("ts >= %s AND ts %s %s", tsNs(fromNs), op, tsNs(toNs)))
	for _, m := range le.Matchers {
		conds = append(conds, matcherSQL(m))
	}
	for _, lf := range pushed {
		conds = append(conds, lineFilterSQL(lf))
	}
	return sqlb.Join(conds, " AND ")
}

// remoteFilter is the part of le's selection the ingesters can apply to
// their hot rows in split mode (tenant and stream matchers).
func (ev *evaluator) remoteFilter(le *LogExpr) store.RemoteFilter {
	f := store.RemoteFilter{Tenant: ev.tenant}
	for _, m := range le.Matchers {
		f.Labels = append(f.Labels, store.LabelMatch{Name: m.Name, Op: m.Type.String(), Value: m.Value})
	}
	return f
}

func toLabels(ks, vs []any, into map[string]string) {
	for i := range ks {
		k, _ := ks[i].(string)
		v, _ := vs[i].(string)
		into[k] = v
	}
}

func labelsFromMap(m map[string]string) model.Labels { return model.FromMap(m) }

// ---- log queries ----
