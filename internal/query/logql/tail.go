package logql

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/novirmor/obsd/internal/store"
)

const (
	// tailOverlap is how late a line may arrive and still be shown. Every poll
	// reads this much again and leaves out the lines it has sent.
	tailOverlap = 30 * time.Second
	// tailMaxLines limits one poll, tailMaxLag how far a tail may fall behind
	// before it skips to the present.
	tailMaxLines = 5000
	tailMaxLag   = 30 * time.Second
)

// Tail follows the lines that match a query. Use it from one goroutine.
type Tail struct {
	e       *Engine
	tenant  string
	le      *LogExpr
	pushed  []*LineFilter
	rest    []Stage
	start   time.Time
	limit   int
	started bool

	fromNs int64 // start of the next window
	seen   map[uint64]sentLine

	maxLines int
}

// sentLine counts equal lines: the same text twice at one time is two lines.
type sentLine struct {
	ts int64
	n  int
}

// NewTail checks the query. The first Poll returns the newest limit lines since
// start.
func (e *Engine) NewTail(tenant, query string, start time.Time, limit int) (*Tail, error) {
	expr, err := Parse(query)
	if err != nil {
		return nil, bad(err)
	}
	le, ok := expr.(*LogExpr)
	if !ok {
		return nil, bad(errors.New("only log selector is supported"))
	}
	if err := ValidateSelector(le.Matchers); err != nil {
		return nil, bad(err)
	}
	pushed, rest := SplitPushdown(le.Stages)
	pl, err := Compile(rest)
	if err != nil {
		return nil, bad(err)
	}
	if pl.Unwrap != nil {
		return nil, bad(errors.New("unwrap is only allowed in metric queries"))
	}
	return &Tail{
		e: e, tenant: tenant, le: le, pushed: pushed, rest: rest, start: start,
		limit: max(0, min(limit, e.opts.MaxLines)), seen: map[uint64]sentLine{}, maxLines: tailMaxLines,
	}, nil
}

// TailBatch is what one Poll found.
type TailBatch struct {
	Streams []Stream
	More    bool      // the poll stopped at its limit: call Poll again at once
	Skipped time.Time // lines up to this time were left out, zero if none
}

// Poll returns the lines up to now that were not returned before, oldest first.
func (t *Tail) Poll(ctx context.Context, now time.Time) (*TailBatch, error) {
	to := now.UnixNano()
	var out *TailBatch
	err := t.e.withSnapshot(ctx, func(ctx context.Context, sn *store.Snapshot) error {
		pl, err := Compile(t.rest) // stages may keep state per query
		if err != nil {
			return bad(err)
		}
		ev := &evaluator{e: t.e, ctx: ctx, sn: sn, tenant: t.tenant}
		if !t.started {
			out, err = t.history(ev, pl, to)
			return err
		}
		out, err = t.next(ev, pl, to)
		return err
	})
	return out, err
}

// history reads the newest limit lines since start.
func (t *Tail) history(ev *evaluator, pl *Pipeline, to int64) (*TailBatch, error) {
	from := min(t.start.UnixNano(), to)
	var lines []*Line
	if t.limit > 0 {
		if err := ev.scan(t.le, t.pushed, from, to, true, false, max(t.limit, 1000), func(l *Line) bool {
			key := lineKey(l)
			if pl.Process(l) {
				lines = append(lines, l)
				t.sent(key, l.Ts, t.seen[key].n+1)
			}
			return len(lines) < t.limit
		}); err != nil {
			t.seen = map[uint64]sentLine{}
			return nil, err
		}
	}
	slices.Reverse(lines)
	t.started = true
	t.fromNs = max(from, to-tailOverlap.Nanoseconds())
	if len(lines) >= t.limit { // older lines stay left out
		t.fromNs = to
		if len(lines) > 0 {
			t.fromNs = max(t.fromNs-tailOverlap.Nanoseconds(), lines[0].Ts)
		}
	}
	t.forget()
	var ss streamSet
	for _, l := range lines {
		ss.add(l)
	}
	return &TailBatch{Streams: ss.streams}, nil
}

func (t *Tail) next(ev *evaluator, pl *Pipeline, to int64) (*TailBatch, error) {
	out := &TailBatch{}
	var ss streamSet
	found := map[uint64]sentLine{}
	n, last := 0, t.fromNs
	err := ev.scan(t.le, t.pushed, t.fromNs, to, true, true, 1000, func(l *Line) bool {
		key := lineKey(l)
		f := sentLine{ts: l.Ts, n: found[key].n + 1}
		found[key], last = f, l.Ts
		if f.n <= t.seen[key].n {
			return true
		}
		if pl.Process(l) {
			ss.add(l)
			n++
		}
		return n < t.maxLines
	})
	if err != nil {
		return nil, err // nothing was marked as sent: the next poll reads it again
	}
	for key, f := range found {
		t.sent(key, f.ts, max(f.n, t.seen[key].n))
	}
	out.Streams, out.More = ss.streams, n >= t.maxLines
	edge := to
	if out.More {
		edge = last
		if to-last > tailMaxLag.Nanoseconds() {
			out.Skipped, out.More = time.Unix(0, to), false
			t.fromNs = to
			t.forget()
			return out, nil
		}
	}
	t.fromNs = max(t.fromNs, edge-tailOverlap.Nanoseconds())
	t.forget()
	return out, nil
}

func (t *Tail) sent(key uint64, ts int64, n int) { t.seen[key] = sentLine{ts: ts, n: n} }

// forget drops the lines no later poll reads again.
func (t *Tail) forget() {
	for key, s := range t.seen {
		if s.ts < t.fromNs {
			delete(t.seen, key)
		}
	}
}

// lineKey identifies a stored line, before the pipeline changes it.
func lineKey(l *Line) uint64 {
	var d xxhash.Digest
	d.Reset()
	_, _ = d.WriteString(strconv.FormatInt(l.Ts, 10))
	_, _ = d.WriteString(labelsFromMap(l.Labels).String())
	_, _ = d.WriteString(l.Body)
	return d.Sum64()
}
