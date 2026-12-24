package logql

// Range aggregations: count/bytes/rate over windows, in SQL or over scanned samples.

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

// rangeAggStreams computes count/bytes range aggregations per integer
// stream_id instead of evaluating map_concat(labels, attrs) per row, in one
// scan. ok=false requests the row-level SQL path: structured metadata
// (attrs) is part of the group key, so the per-stream shortcut is only
// equivalent when attrs is constant within each stream on the counted rows
// — the common case: converters store level detection and service identity
// there. The scan checks that with min/max of hash(attrs) per (stream,
// step) group. (A 64-bit hash collision between two different attrs maps of
// one stream would go unnoticed.) Resolving streams in a separate GROUP BY
// over the same rows first cost 65-75% of the query.
func (ev *evaluator) rangeAggStreams(ra *RangeAgg, g grid, gr *Grouping, pushed []*LineFilter, fromNs, toNs int64) (*vec, bool, error) {
	agg := sqlb.Fmt("count(*)::DOUBLE")
	cols := sqlb.Fmt("stream_id, epoch_ns(ts) AS st, labels, attrs, hash(attrs) AS ah")
	if strings.HasPrefix(ra.Op, "bytes") {
		agg = sqlb.Fmt("sum(l.b)::DOUBLE")
		cols = sqlb.Fmt("%s, strlen(body) AS b", cols)
	}
	if ra.Op == "rate" || ra.Op == "bytes_rate" {
		agg = sqlb.Fmt("%s / %s", agg, sqlb.Float(ra.Range.Seconds()))
	}
	counts := sqlb.Fmt(`WITH steps AS (SELECT range AS t FROM range(%s::BIGINT, %s::BIGINT, %s::BIGINT)),
		l AS (SELECT %s FROM %s WHERE %s)
		SELECT stream_id, s.t, %s, min(l.ah), max(l.ah),
			map_keys(any_value(l.labels)), map_values(any_value(l.labels)), map_keys(any_value(l.attrs)), map_values(any_value(l.attrs))
		FROM steps s JOIN l ON l.st > (s.t - %s) * 1000000 AND l.st <= (s.t - %s) * 1000000
		GROUP BY stream_id, s.t`,
		sqlb.Int(g.start), sqlb.Int(g.end+1), sqlb.Int(g.step), cols, ev.sn.FromSince(ev.ctx, store.Logs, fromNs, ev.remoteFilter(ra.Log), logCols...),
		ev.where(ra.Log, pushed, fromNs, toNs, true), agg, sqlb.Int(ra.Offset.Milliseconds()+rng(ra)), sqlb.Int(ra.Offset.Milliseconds()))
	rows, err := ev.e.st.Query(ev.ctx, counts)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	type stream struct {
		group model.Labels
		key   string
		attrs uint64 // hash of the stream's attrs, constant or we fall back
	}
	streams := map[uint64]*stream{}
	groups := map[string]model.Labels{}
	sums := map[string]map[int64]float64{}
	for rows.Next() {
		var id, lo, hi uint64
		var t int64
		var f float64
		var ks, vs, aks, avs []any
		if err := rows.Scan(&id, &t, &f, &lo, &hi, &ks, &vs, &aks, &avs); err != nil {
			return nil, false, err
		}
		st := streams[id]
		if st == nil {
			m := map[string]string{}
			toLabels(ks, vs, m)
			toLabels(aks, avs, m)
			ls := labelsFromMap(m)
			if gr != nil {
				ls = applyGrouping(ls, gr)
			}
			st = &stream{group: ls, key: ls.String(), attrs: lo}
			streams[id] = st
			groups[st.key] = ls
		}
		if lo != hi || lo != st.attrs {
			return nil, false, nil // attrs vary within the stream
		}
		if sums[st.key] == nil {
			sums[st.key] = map[int64]float64{}
		}
		sums[st.key][t] += f
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	out := newVec()
	for key, ts := range sums {
		for t, f := range ts {
			out.add(groups[key], t, f)
		}
	}
	return out, true, nil
}

func rng(ra *RangeAgg) int64 { return ra.Range.Milliseconds() }

// A bare sum discards every grouping label, even when structured metadata
// varies inside one stream. Count directly by step; the inner join omits
// steps with no matches instead of manufacturing zero-valued samples.
func (ev *evaluator) totalCount(ra *RangeAgg, g grid) (*vec, error) {
	if err := ValidateSelector(ra.Log.Matchers); err != nil {
		return nil, bad(err)
	}
	window, off := rng(ra), ra.Offset.Milliseconds()
	from, to := (g.start-off-window)*1e6, (g.end-off)*1e6
	pushed, _ := SplitPushdown(ra.Log.Stages)
	query := sqlb.Fmt(`WITH steps AS (SELECT range AS t FROM range(%s::BIGINT, %s::BIGINT, %s::BIGINT)),
		l AS (SELECT epoch_ns(ts) AS st FROM %s WHERE %s)
		SELECT s.t, count(*) FROM steps s JOIN l
		ON l.st > (s.t - %s) * 1000000 AND l.st <= (s.t - %s) * 1000000 GROUP BY s.t`,
		sqlb.Int(g.start), sqlb.Int(g.end+1), sqlb.Int(g.step), ev.sn.FromSince(ev.ctx, store.Logs, from, ev.remoteFilter(ra.Log), "tenant_id", "ts", "labels", "body"),
		ev.where(ra.Log, pushed, from, to, true), sqlb.Int(off+window), sqlb.Int(off))
	rows, err := ev.e.st.Query(ev.ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := newVec()
	for rows.Next() {
		var t, count int64
		if err := rows.Scan(&t, &count); err != nil {
			return nil, err
		}
		out.add(model.Labels{}, t, float64(count))
	}
	return out, rows.Err()
}

func (ev *evaluator) rangeAgg(ra *RangeAgg, g grid, pg *pushGrouping) (*vec, error) {
	if err := ValidateSelector(ra.Log.Matchers); err != nil {
		return nil, bad(err)
	}
	if ra.Op == "absent_over_time" {
		return ev.absentOverTime(ra, g)
	}
	rng, off := ra.Range.Milliseconds(), ra.Offset.Milliseconds()
	fromNs := (g.start - off - rng) * 1e6
	toNs := (g.end - off) * 1e6
	pushed, rest := SplitPushdown(ra.Log.Stages)
	if fastPathOK(ra) {
		return ev.rangeAggFast(ra, g, pg, pushed, fromNs, toNs, rng, off)
	}
	pl, err := Compile(rest)
	if err != nil {
		return nil, bad(err)
	}
	if err := validateUnwrap(ra.Op, pl.Unwrap != nil); err != nil {
		return nil, err
	}
	byKey, keyLabels, err := ev.scanRangeSamples(ra, pl, pushed, fromNs, toNs)
	if err != nil {
		return nil, err
	}
	return evalRangeWindows(ra, byKey, keyLabels, g, rng, off), nil
}

func (ev *evaluator) absentOverTime(ra *RangeAgg, g grid) (*vec, error) {
	cnt := *ra
	cnt.Op = "count_over_time"
	child, err := ev.rangeAgg(&cnt, g, &pushGrouping{&Grouping{}})
	if err != nil {
		return nil, err
	}
	present := map[int64]bool{}
	for _, s := range child.series {
		for _, p := range s.Points {
			present[p.T] = true
		}
	}
	ls := map[string]string{}
	for _, m := range ra.Log.Matchers {
		if m.Type == labels.MatchEqual {
			ls[m.Name] = m.Value
		}
	}
	out := newVec()
	for _, t := range g.steps() {
		if !present[t] {
			out.add(model.FromMap(ls), t, 1)
		}
	}
	return out, nil
}

func (ev *evaluator) rangeAggFast(ra *RangeAgg, g grid, pg *pushGrouping, pushed []*LineFilter, fromNs, toNs, rng, off int64) (*vec, error) {
	var gr *Grouping
	if pg != nil {
		gr = pg.g
	}
	if v, ok, err := ev.rangeAggStreams(ra, g, gr, pushed, fromNs, toNs); ok || err != nil {
		return v, err
	}
	agg := sqlb.Fmt("count(*)::DOUBLE")
	if strings.HasPrefix(ra.Op, "bytes") {
		agg = sqlb.Fmt("sum(l.bytes)::DOUBLE")
	}
	if ra.Op == "rate" || ra.Op == "bytes_rate" {
		agg = sqlb.Fmt("%s / %s", agg, sqlb.Float(ra.Range.Seconds()))
	}
	query := sqlb.Fmt(`WITH steps AS (SELECT range AS t FROM range(%s::BIGINT, %s::BIGINT, %s::BIGINT)),
			l AS (SELECT epoch_ns(ts) AS st, %s AS g, strlen(body) AS bytes FROM %s WHERE %s)
			SELECT map_keys(l.g), map_values(l.g), s.t, %s FROM steps s JOIN l ON l.st > (s.t - %s) * 1000000 AND l.st <= (s.t - %s) * 1000000
			GROUP BY l.g, s.t`,
		sqlb.Int(g.start), sqlb.Int(g.end+1), sqlb.Int(g.step), groupExpr(gr, sqlb.Fmt("map_concat(labels, attrs)")), ev.sn.FromSince(ev.ctx, store.Logs, fromNs, ev.remoteFilter(ra.Log), logCols...),
		ev.where(ra.Log, pushed, fromNs, toNs, true), agg, sqlb.Int(off+rng), sqlb.Int(off))
	rows, err := ev.e.st.Query(ev.ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := newVec()
	for rows.Next() {
		var ks, vs []any
		var t int64
		var f float64
		if err := rows.Scan(&ks, &vs, &t, &f); err != nil {
			return nil, err
		}
		m := map[string]string{}
		toLabels(ks, vs, m)
		out.add(model.FromMap(m), t, f)
	}
	return out, rows.Err()
}

var unwrapRangeOps = map[string]bool{
	"sum_over_time": true, "avg_over_time": true, "min_over_time": true, "max_over_time": true,
	"stddev_over_time": true, "stdvar_over_time": true, "quantile_over_time": true, "first_over_time": true,
	"last_over_time": true, "rate_counter": true,
}

func validateUnwrap(op string, hasUnwrap bool) error {
	if unwrapRangeOps[op] && !hasUnwrap {
		return bad(fmt.Errorf("%s requires an unwrap expression", op))
	}
	if hasUnwrap && !unwrapRangeOps[op] && op != "rate" {
		return bad(fmt.Errorf("%s does not support unwrap", op))
	}
	return nil
}

type rangeSample struct {
	t int64 // ms
	v float64
}

func (ev *evaluator) scanRangeSamples(ra *RangeAgg, pl *Pipeline, pushed []*LineFilter, fromNs, toNs int64) (map[string][]rangeSample, map[string]model.Labels, error) {
	byKey := map[string][]rangeSample{}
	keyLabels := map[string]model.Labels{}
	lines := 0
	var tooMany bool
	err := ev.scan(ra.Log, pushed, fromNs, toNs, true, true, maxPage, func(l *Line) bool {
		lines++
		if lines > ev.e.opts.MaxMetricLines {
			tooMany = true
			return false
		}
		if !pl.Process(l) {
			return true
		}
		if pl.Unwrap != nil {
			delete(l.Labels, pl.Unwrap.Label)
		}
		ls := labelsFromMap(l.Labels)
		if ra.Grouping != nil {
			ls = applyGrouping(ls, ra.Grouping)
		}
		k := ls.String()
		keyLabels[k] = ls
		v := 1.0
		switch {
		case pl.Unwrap != nil:
			v = l.Value
		case strings.HasPrefix(ra.Op, "bytes"):
			v = float64(len(l.Body))
		}
		byKey[k] = append(byKey[k], rangeSample{t: l.Ts / 1e6, v: v})
		return true
	})
	if err != nil {
		return nil, nil, err
	}
	if tooMany {
		return nil, nil, bad(fmt.Errorf("metric query matched more than %d lines; narrow the selector or add line filters", ev.e.opts.MaxMetricLines))
	}
	return byKey, keyLabels, nil
}

func evalRangeWindows(ra *RangeAgg, byKey map[string][]rangeSample, keyLabels map[string]model.Labels, g grid, rng, off int64) *vec {
	out := newVec()
	steps := g.steps()
	for k, ss := range byKey {
		sort.Slice(ss, func(i, j int) bool { return ss[i].t < ss[j].t })
		lo, hi := 0, 0
		for _, t := range steps {
			ws, we := t-off-rng, t-off
			for lo < len(ss) && ss[lo].t <= ws {
				lo++
			}
			if hi < lo {
				hi = lo
			}
			for hi < len(ss) && ss[hi].t <= we {
				hi++
			}
			w := ss[lo:hi]
			if len(w) == 0 {
				continue
			}
			vals := make([]float64, len(w))
			for i, s := range w {
				vals[i] = s.v
			}
			f, ok := rangeValue(ra, vals, w[0].t, func() []sqlfn.Point {
				pts := make([]sqlfn.Point, len(w))
				for i, s := range w {
					pts[i] = sqlfn.Point{T: s.t, F: s.v}
				}
				return pts
			}, ws, we, t)
			if ok {
				out.add(keyLabels[k], t, f)
			}
		}
	}
	return out
}

func rangeValue(ra *RangeAgg, vals []float64, _ int64, pts func() []sqlfn.Point, ws, we, t int64) (float64, bool) {
	n := float64(len(vals))
	sum := 0.0
	for _, v := range vals {
		sum += v
	}
	sec := ra.Range.Seconds()
	switch ra.Op {
	case "count_over_time":
		return n, true
	case "rate":
		if len(vals) > 0 && ra.Log != nil {
			// rate without unwrap counts lines; with unwrap it sums values.
			return sum / sec, true
		}
	case "bytes_over_time", "sum_over_time":
		return sum, true
	case "bytes_rate":
		return sum / sec, true
	case "avg_over_time":
		return sum / n, true
	case "min_over_time":
		m := math.Inf(1)
		for _, v := range vals {
			m = math.Min(m, v)
		}
		return m, true
	case "max_over_time":
		m := math.Inf(-1)
		for _, v := range vals {
			m = math.Max(m, v)
		}
		return m, true
	case "first_over_time":
		return vals[0], true
	case "last_over_time":
		return vals[len(vals)-1], true
	case "stddev_over_time", "stdvar_over_time":
		return sqlfn.EvalRange(ra.Op, pts(), ws, we, t, 0)
	case "quantile_over_time":
		return sqlfn.EvalRange("quantile_over_time", pts(), ws, we, t, ra.Param)
	case "rate_counter":
		return sqlfn.EvalRange("rate", pts(), ws, we, t, 0)
	}
	return 0, false
}
