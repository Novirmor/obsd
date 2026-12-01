package logql

// Log queries: scan matching lines in order and apply the pipeline.

import (
	"fmt"
	"sort"
	"time"

	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

// scan streams matching lines in order, calling fn until it returns false.
func (ev *evaluator) scan(le *LogExpr, pushed []*LineFilter, fromNs, toNs int64, endInclusive, forward bool, batch int, fn func(l *Line) bool) error {
	order := sqlb.Fmt("DESC")
	if forward {
		order = sqlb.Fmt("ASC")
	}
	where := ev.where(le, pushed, fromNs, toNs, endInclusive)
	offset := 0
	for {
		query := sqlb.Fmt(`SELECT epoch_ns(ts), map_keys(labels), map_values(labels), map_keys(attrs), map_values(attrs), body
			FROM %s WHERE %s ORDER BY ts %s, stream_id, body LIMIT %s OFFSET %s`, ev.sn.FromSince(ev.ctx, store.Logs, fromNs, ev.remoteFilter(le)), where, order, sqlb.Int(batch), sqlb.Int(offset))
		rows, err := ev.e.st.DB.QueryContext(ev.ctx, query.String())
		if err != nil {
			if ev.ctx.Err() != nil {
				return fmt.Errorf("query timed out: %w", ev.ctx.Err())
			}
			return err
		}
		n := 0
		stop := false
		for rows.Next() {
			n++
			var ts int64
			var lk, lv, ak, av []any
			var body string
			if err := rows.Scan(&ts, &lk, &lv, &ak, &av, &body); err != nil {
				rows.Close()
				return err
			}
			ev.stats.LinesScanned++
			ev.stats.BytesScanned += int64(len(body))
			l := &Line{Ts: ts, Body: body, Labels: make(map[string]string, len(lk)+len(ak))}
			toLabels(ak, av, l.Labels)
			toLabels(lk, lv, l.Labels)
			if !stop && !fn(l) {
				stop = true
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if stop || n < batch {
			return nil
		}
		offset += batch
	}
}

func (ev *evaluator) logQuery(le *LogExpr, r Request) (*Result, error) {
	if err := ValidateSelector(le.Matchers); err != nil {
		return nil, bad(err)
	}
	pushed, rest := SplitPushdown(le.Stages)
	pl, err := Compile(rest)
	if err != nil {
		return nil, bad(err)
	}
	if pl.Unwrap != nil {
		return nil, bad(fmt.Errorf("unwrap is only allowed in metric queries"))
	}
	limit := r.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > ev.e.opts.MaxLines {
		limit = ev.e.opts.MaxLines
	}
	from, to := r.Start.UnixNano(), r.End.UnixNano()
	endInclusive := false
	if r.Instant {
		from, endInclusive = r.End.Add(-time.Hour).UnixNano(), true
	}
	batch := limit
	if len(rest) > 0 {
		batch = max(limit*4, 1000)
	}
	idx := map[string]int{}
	var streams []Stream
	count := 0
	err = ev.scan(le, pushed, from, to, endInclusive, r.Forward, batch, func(l *Line) bool {
		if !pl.Process(l) {
			return true
		}
		ls := labelsFromMap(l.Labels)
		key := ls.String()
		i, ok := idx[key]
		if !ok {
			i = len(streams)
			idx[key] = i
			streams = append(streams, Stream{Labels: ls})
		}
		streams[i].Entries = append(streams[i].Entries, Entry{Ts: l.Ts, Line: l.Body})
		count++
		return count < limit
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(streams, func(i, j int) bool { return streams[i].Labels.String() < streams[j].Labels.String() })
	return &Result{Type: TypeStreams, Streams: streams}, nil
}

// ---- metric queries ----
