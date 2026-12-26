package logql

// Log queries: scan matching lines in order and apply the pipeline.

import (
	"fmt"
	"sort"
	"time"

	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

// maxPage is the most lines a scan reads with one SQL query.
const maxPage = 50000

// page is what a scan has still to read: a time range, less the first offset
// lines of it.
type page struct {
	fromNs, toNs int64
	endInclusive bool
	offset       int
}

// next moves on past a page that ended with atLast lines at the time last.
func (p *page) next(last int64, atLast int, forward bool) {
	edge := p.toNs
	if forward {
		edge = p.fromNs
	}
	if last != edge || (!forward && !p.endInclusive) {
		p.offset = 0 // else the page before ended at this time too: skip its lines as well
	}
	p.offset += atLast
	if forward {
		p.fromNs = last
	} else {
		p.toNs, p.endInclusive = last, true
	}
}

func nameSet(names []any) map[string]bool {
	out := make(map[string]bool, len(names))
	for _, n := range names {
		if s, ok := n.(string); ok {
			out[s] = true
		}
	}
	return out
}

// scan streams matching lines in order, calling fn until it returns false.
// Each page starts at the time of the last line read instead of skipping all
// lines before it, so reading n lines costs n and not n², and the lake prunes
// the files a page is past. OFFSET skips only the lines already read at that
// exact time. Pages double up to maxPage: a scan that needs a second page
// has a filter that drops most lines.
func (ev *evaluator) scan(le *LogExpr, pushed []*LineFilter, fromNs, toNs int64, endInclusive, forward bool, batch int, fn func(l *Line) bool) error {
	order := sqlb.Fmt("DESC")
	if forward {
		order = sqlb.Fmt("ASC")
	}
	pg := page{fromNs: fromNs, toNs: toNs, endInclusive: endInclusive}
	for {
		where := ev.where(le, pushed, pg.fromNs, pg.toNs, pg.endInclusive)
		query := sqlb.Fmt(`SELECT epoch_ns(ts), map_keys(labels), map_values(labels), map_keys(attrs), map_values(attrs), body
			FROM %s WHERE %s ORDER BY ts %s, stream_id, body LIMIT %s OFFSET %s`, ev.sn.FromSince(ev.ctx, store.Logs, pg.fromNs, ev.remoteFilter(le), logCols...), where, order, sqlb.Int(batch), sqlb.Int(pg.offset))
		rows, err := ev.e.st.Query(ev.ctx, query)
		if err != nil {
			if ev.ctx.Err() != nil {
				return fmt.Errorf("query timed out: %w", ev.ctx.Err())
			}
			return err
		}
		n, atLast := 0, 0 // atLast: lines of this page at the time last
		var last int64
		stop := false
		for rows.Next() {
			var ts int64
			var lk, lv, ak, av []any
			var body string
			if err := rows.Scan(&ts, &lk, &lv, &ak, &av, &body); err != nil {
				rows.Close()
				return err
			}
			if n == 0 || ts != last {
				last, atLast = ts, 0
			}
			n++
			atLast++
			ev.stats.LinesScanned++
			ev.stats.BytesScanned += int64(len(body))
			l := &Line{Ts: ts, Body: body, Labels: make(map[string]string, len(lk)+len(ak))}
			toLabels(ak, av, l.Labels)
			toLabels(lk, lv, l.Labels)
			if ev.markStream {
				l.stream = nameSet(lk)
			}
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
		pg.next(last, atLast, forward)
		batch = max(batch, min(2*batch, maxPage))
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
	var ss streamSet
	count := 0
	err = ev.scan(le, pushed, from, to, endInclusive, r.Forward, batch, func(l *Line) bool {
		if !pl.Process(l) {
			return true
		}
		ss.add(l)
		count++
		return count < limit
	})
	if err != nil {
		return nil, err
	}
	streams := ss.streams
	sort.Slice(streams, func(i, j int) bool { return streams[i].Labels.String() < streams[j].Labels.String() })
	return &Result{Type: TypeStreams, Streams: streams}, nil
}

// streamSet groups lines by their labels, in the order of their first line.
type streamSet struct {
	idx     map[string]int
	streams []Stream
}

func (s *streamSet) add(l *Line) {
	ls := labelsFromMap(l.Labels)
	key := ls.String()
	i, ok := s.idx[key]
	if !ok {
		if s.idx == nil {
			s.idx = map[string]int{}
		}
		i = len(s.streams)
		s.idx[key] = i
		s.streams = append(s.streams, Stream{Labels: ls})
	}
	s.streams[i].Entries = append(s.streams[i].Entries, Entry{Ts: l.Ts, Line: l.Body})
}

// ---- metric queries ----
