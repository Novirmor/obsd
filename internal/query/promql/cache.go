package promql

import (
	"container/list"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/prometheus/promql/parser"

	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// Results cache for range queries (plan 2.8).
//
// A range query's points are independent per grid time t = start + k·step,
// so a refreshing dashboard can reuse the points it computed before and
// evaluate only the new tail. Points older than "compute time − late" are
// kept: an on-time write cannot change them, and late writes stamp their
// series (store.markLate), which invalidates the entries whose selectors
// match one of those series. Retention invalidates everything.
//
// This backend is process-local and only correct where the same process
// accepts the writes (standalone). With more than one querier the plan
// uses Redis, with the marks shared, behind the same lookup.

const (
	defaultCacheBytes = 16 << 20
	defaultCacheLate  = 5 * time.Minute
)

type resultsCache struct {
	late    time.Duration
	entries entryStore

	hits, partial, misses atomic.Int64
}

// entryStore holds cached entries: an in-process LRU (one querier) or
// Redis (several queriers), see cache_redis.go.
type entryStore interface {
	get(ctx context.Context, key string) *cacheEntry
	put(ctx context.Context, ent *cacheEntry)
	drop(ctx context.Context, key string)
}

type lruEntries struct {
	max   int64
	mu    sync.Mutex
	used  int64
	lru   *list.List // front = most recent; values are *cacheEntry
	items map[string]*list.Element
}

type cacheEntry struct {
	key      string
	from, to int64 // grid points covered, inclusive (Unix ms)
	seq      int64 // store.LateSeq before the snapshot that computed it
	series   []Series
	size     int64
}

// cacheOptions reads OBSD_RESULTS_CACHE_BYTES (local LRU size, 0
// disables the cache) and OBSD_RESULTS_CACHE_LATE, using the environment
// like the other runtime knobs.
func cacheOptions() (max int64, late time.Duration, err error) {
	if max, err = envvar.Int("OBSD_RESULTS_CACHE_BYTES", defaultCacheBytes, 0); err != nil {
		return 0, 0, err
	}
	if late, err = envvar.Duration("OBSD_RESULTS_CACHE_LATE", defaultCacheLate, time.Millisecond, true); err != nil {
		return 0, 0, err
	}
	return max, late, nil
}

// CacheLate is the lateness bound of the results cache, for ingesters
// that mark late writes into a shared backend.
func CacheLate() (time.Duration, error) {
	_, late, err := cacheOptions()
	return late, err
}

// ValidateCacheOptions rejects invalid settings even on nodes without a cache,
// so a later role or topology change cannot silently use a different bound.
func ValidateCacheOptions() error {
	_, _, err := cacheOptions()
	return err
}

// EnableResultsCache turns the cache on for this engine. Call it only where
// the engine's store also accepts the writes (both roles in one process).
func (e *Engine) EnableResultsCache() error {
	max, late, err := cacheOptions()
	if err != nil || max == 0 {
		return err
	}
	e.st.EnableLateMarks(late)
	e.cache = &resultsCache{late: late, entries: &lruEntries{max: max, lru: list.New(), items: map[string]*list.Element{}}}
	return nil
}

// CacheStats reports hits (fully cached), partial hits and misses.
func (e *Engine) CacheStats() (hits, partial, misses int64) {
	if e.cache == nil {
		return 0, 0, 0
	}
	return e.cache.hits.Load(), e.cache.partial.Load(), e.cache.misses.Load()
}

func (c *lruEntries) get(_ context.Context, key string) *cacheEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	el := c.items[key]
	if el == nil {
		return nil
	}
	c.lru.MoveToFront(el)
	return el.Value.(*cacheEntry)
}

func (c *lruEntries) put(_ context.Context, ent *cacheEntry) {
	if ent.size > c.max/4 {
		return // one huge result must not flush everything else
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old := c.items[ent.key]; old != nil {
		c.used -= old.Value.(*cacheEntry).size
		c.lru.Remove(old)
	}
	c.items[ent.key] = c.lru.PushFront(ent)
	c.used += ent.size
	for c.used > c.max {
		back := c.lru.Back()
		victim := back.Value.(*cacheEntry)
		c.lru.Remove(back)
		delete(c.items, victim.key)
		c.used -= victim.size
	}
}

func (c *lruEntries) drop(_ context.Context, key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el := c.items[key]; el != nil {
		c.used -= el.Value.(*cacheEntry).size
		c.lru.Remove(el)
		delete(c.items, key)
	}
}

// cacheable reports whether points of expr can be computed in pieces: an
// @ start() / end() modifier refers to the query's own range, which a
// piece changes.
func cacheable(expr parser.Expr) bool {
	ok := true
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		switch n := n.(type) {
		case *parser.VectorSelector:
			if n.StartOrEnd != 0 || n.Timestamp != nil {
				ok = false
			}
		case *parser.SubqueryExpr:
			if n.StartOrEnd != 0 || n.Timestamp != nil {
				ok = false
			}
		}
		return nil
	})
	return ok
}

// reach is how far before a point the expression may read samples: the
// sum of every range, offset and subquery span, plus the lookback. A
// generous bound only widens the series checked for late writes.
func reach(expr parser.Expr, lookback int64) int64 {
	r := lookback
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		switch n := n.(type) {
		case *parser.MatrixSelector:
			r += n.Range.Milliseconds()
		case *parser.VectorSelector:
			if n.OriginalOffset > 0 {
				r += n.OriginalOffset.Milliseconds()
			}
		case *parser.SubqueryExpr:
			r += n.Range.Milliseconds()
			if n.OriginalOffset > 0 {
				r += n.OriginalOffset.Milliseconds()
			}
		}
		return nil
	})
	return r
}

// stale reports whether a series selected by expr in [from−reach, to] got
// a late write after seq. Without the series index it cannot tell, and
// says stale.
func (e *Engine) stale(ctx context.Context, tenant string, expr parser.Expr, from, to, seq int64) bool {
	sn, err := e.st.Acquire(ctx, store.SignalMetrics)
	if err != nil {
		return true
	}
	defer sn.Release()
	lo, hi := from-reach(expr, e.opts.Lookback.Milliseconds()), to
	var ids []uint64
	failed := false
	parser.Inspect(expr, func(n parser.Node, _ []parser.Node) error {
		vs, ok := n.(*parser.VectorSelector)
		if !ok || failed {
			return nil
		}
		refs, indexed, err := sn.MatchSeries(ctx, tenant, vs.Name, epochDay(lo), epochDay(hi), func(ls model.Labels) bool {
			for _, m := range vs.LabelMatchers {
				if !m.Matches(ls.Get(m.Name)) {
					return false
				}
			}
			return true
		})
		if err != nil || !indexed {
			failed = true // reported as stale below
			return nil    //nolint:nilerr // see failed
		}
		for _, r := range refs {
			ids = append(ids, r.ID)
		}
		return nil
	})
	if failed {
		return true
	}
	stale, err := e.st.LateSince(ctx, ids, seq)
	return stale || err != nil
}

// cachedRange answers a range query from cached points plus a fresh
// evaluation of the uncovered tail. start, end and step are grid-aligned
// Unix ms as in exec.
func (e *Engine) cachedRange(ctx context.Context, tenant, q string, start, end, step int64) (*Result, error) {
	c := e.cache
	expr, err := e.Parse(q)
	if err != nil {
		return nil, err
	}
	// Cacheable points end before compute time − late.
	horizon := time.Now().Add(-c.late).UnixMilli()
	if !cacheable(expr) || horizon <= start {
		return e.exec(ctx, tenant, q, start, end, step, false)
	}
	keep := start + (horizon-1-start)/step*step // last grid point we may keep
	key := fmt.Sprintf("%s\x00%d\x00%d\x00%s", tenant, step, ((start%step)+step)%step, q)
	seq, err := e.st.LateSeq(ctx) // before any snapshot below
	if err != nil {               // marks unreachable: answer without the cache
		return e.exec(ctx, tenant, q, start, end, step, false)
	}

	var head []Series
	from := start
	if ent := c.entries.get(ctx, key); ent != nil && ent.from <= start && start <= ent.to {
		if e.stale(ctx, tenant, expr, ent.from, ent.to, ent.seq) {
			c.entries.drop(ctx, key)
		} else {
			head = slicePoints(ent.series, start, min(ent.to, end))
			from = ent.to + step
		}
	}
	var res *Result
	switch {
	case from > end: // everything cached
		c.hits.Add(1)
		res = &Result{Type: TypeMatrix, Series: head}
	default:
		tail, err := e.exec(ctx, tenant, q, from, end, step, false)
		if err != nil {
			return nil, err
		}
		if tail.Type != TypeMatrix {
			c.entries.drop(ctx, key)
			return tail, nil
		}
		if head == nil {
			c.misses.Add(1)
			res = tail
		} else {
			c.partial.Add(1)
			res = &Result{Type: TypeMatrix, Series: mergeSeries(head, tail.Series), SQL: tail.SQL}
		}
	}
	if keepTo := min(keep, end); keepTo >= start {
		kept := slicePoints(res.Series, start, keepTo)
		// seq was read before both the staleness check of the reused part
		// and the snapshot of the new part, so it is valid for all of it.
		c.entries.put(ctx, &cacheEntry{key: key, from: start, to: keepTo, seq: seq, series: kept, size: seriesSize(kept)})
	}
	return res, nil
}

// slicePoints returns the series' points in [from, to], dropping series
// left without points. Points are shared, not copied.
func slicePoints(ss []Series, from, to int64) []Series {
	out := make([]Series, 0, len(ss))
	for _, s := range ss {
		lo, _ := slices.BinarySearchFunc(s.Points, from, func(p Point, t int64) int { return cmpInt(p.T, t) })
		hi, found := slices.BinarySearchFunc(s.Points, to, func(p Point, t int64) int { return cmpInt(p.T, t) })
		if found {
			hi++
		}
		if hi > lo {
			out = append(out, Series{Labels: s.Labels, Points: s.Points[lo:hi:hi]})
		}
	}
	return out
}

// mergeSeries concatenates head and tail per label set, keeping the
// matrix order of exec (by Labels.String()).
func mergeSeries(head, tail []Series) []Series {
	byKey := make(map[string]int, len(head)+len(tail))
	out := make([]Series, 0, len(head)+len(tail))
	for _, part := range [][]Series{head, tail} {
		for _, s := range part {
			k := s.Labels.String()
			if i, ok := byKey[k]; ok {
				out[i].Points = append(slices.Clip(out[i].Points), s.Points...)
				continue
			}
			byKey[k] = len(out)
			out = append(out, Series{Labels: s.Labels, Points: s.Points})
		}
	}
	slices.SortFunc(out, func(a, b Series) int { return strings.Compare(a.Labels.String(), b.Labels.String()) })
	return out
}

func seriesSize(ss []Series) int64 {
	n := int64(64)
	for _, s := range ss {
		n += 48 + int64(len(s.Points))*16
		for _, l := range s.Labels {
			n += int64(len(l.Name)+len(l.Value)) + 32
		}
	}
	return n
}

// epochDay is the UTC day number of a Unix ms time (the series index's unit).
func epochDay(ms int64) int64 { return time.UnixMilli(ms).UTC().Unix() / 86400 }

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
