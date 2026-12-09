package store

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Late-write marks for the query results cache. A sample older than the
// lateness bound when it is appended can change already computed query
// points; on-time samples cannot, since a cache never keeps points newer
// than "compute time minus lateness". Each append batch with late samples
// takes a sequence number and stamps its series with it. A cached result
// recorded at sequence q is stale if one of its series carries a mark
// after q, or if everything was invalidated after q (retention).
//
// Ordering: marks are taken under the signal's lock before the rows are
// appended, and every reader (Acquire locally, ServeHot for a remote
// querier) first makes appended rows visible under that same lock. A
// reader that read the sequence before acquiring therefore either sees the
// rows or a mark newer than its sequence.
//
// Two backends: local (standalone, the process sees every write) and
// Redis (split: ingesters mark, queriers check), see late_redis.go.

type lateBackend interface {
	seq(ctx context.Context) (int64, error)
	since(ctx context.Context, ids []uint64, seq int64) (bool, error)
	mark(ctx context.Context, ids []uint64) error
	invalidateAll(ctx context.Context) error
}

const (
	lateMarksMax     = 1 << 20 // series with marks; past it, invalidate all and start over
	maxPooledLateIDs = 16384
)

var lateIDsPool = sync.Pool{
	New: func() any {
		s := make([]uint64, 0, 256)
		return &s
	},
}

func putLateIDs(bp *[]uint64, ids []uint64) {
	if cap(ids) <= maxPooledLateIDs {
		*bp = ids[:0]
		lateIDsPool.Put(bp)
	}
}

type lateMarks struct {
	lateMs  atomic.Int64 // 0: marks off
	backend lateBackend

	// Deferred marking (Redis): writes only collect the late series here;
	// they are published before the rows can reach any querier, i.e.
	// before ServeHot answers and before a flush commits (publishLate).
	// Writes then never wait on Redis, and repeated late writes to the
	// same series between two publications cost one mark.
	deferred bool
	mu       sync.Mutex
	pending  map[uint64]struct{}

	// publishMu serializes publishLate. A publication takes the pending
	// set out before it calls Redis and puts it back on failure; a second
	// publisher in that window would see nothing pending and expose rows
	// whose marks never went out.
	publishMu sync.Mutex
}

// EnableLateMarks turns local marking on with the given lateness bound.
func (s *Store) EnableLateMarks(late time.Duration) {
	s.late.backend = &localMarks{series: map[uint64]int64{}}
	s.late.lateMs.Store(late.Milliseconds())
}

// LateSeq returns the current mark sequence. Read it before acquiring the
// snapshot a cached result is computed from.
func (s *Store) LateSeq(ctx context.Context) (int64, error) {
	if s.late.backend == nil {
		return 0, nil
	}
	return s.late.backend.seq(ctx)
}

// LateSince reports whether any of ids got a late write, or everything
// was invalidated, after seq.
func (s *Store) LateSince(ctx context.Context, ids []uint64, seq int64) (bool, error) {
	if s.late.backend == nil {
		return true, nil
	}
	return s.late.backend.since(ctx, ids, seq)
}

// InvalidateCached marks every cached result stale (retention, deletes).
func (s *Store) InvalidateCached() {
	if s.late.backend == nil {
		return
	}
	if err := s.late.backend.invalidateAll(context.Background()); err != nil {
		s.log.Error("results cache invalidation failed", "err", err)
	}
}

// markLate stamps the series of b's late samples. Called on the append
// path before the rows can become visible to any snapshot. With the local
// backend the mark is immediate; deferred (Redis) marks are collected and
// published by publishLate before the rows are served or committed.
func (s *Store) markLate(b *Batch) error {
	lateMs := s.late.lateMs.Load()
	if lateMs == 0 || s.late.backend == nil {
		return nil
	}
	bound := time.Now().UnixMilli() - lateMs
	bp := lateIDsPool.Get().(*[]uint64)
	ids := (*bp)[:0]
	for _, p := range b.Samples {
		if p.T < bound {
			ids = append(ids, p.SeriesID)
		}
	}
	for _, r := range b.Rows[MetricsSamples] {
		if len(r) >= 3 {
			id, ok1 := r[1].(uint64)
			ts, ok2 := r[2].(time.Time)
			if ok1 && ok2 && ts.UnixMilli() < bound {
				ids = append(ids, id)
			}
		}
	}
	for _, r := range b.Rows[MetricsHistograms] {
		if len(r) >= 3 {
			id, ok1 := r[1].(uint64)
			ts, ok2 := r[2].(time.Time)
			if ok1 && ok2 && ts.UnixMilli() < bound {
				ids = append(ids, id)
			}
		}
	}
	if len(ids) == 0 {
		putLateIDs(bp, ids)
		return nil
	}
	if s.late.deferred {
		s.late.mu.Lock()
		for _, id := range ids {
			s.late.pending[id] = struct{}{}
		}
		s.late.mu.Unlock()
		putLateIDs(bp, ids)
		return nil
	}
	err := s.late.backend.mark(context.Background(), ids)
	putLateIDs(bp, ids)
	return err
}

// retryLate publishes marks left pending by a failed publishLate, so they
// reach Redis as soon as it is back instead of with the next query or
// flush. Until then queries that read those rows fail and flushes that
// would commit them retry (see publishLate).
func (s *Store) retryLate() {
	if !s.late.deferred || s.LateMarksPending() == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.publishLate(ctx); err != nil {
		s.log.Debug("late-write marks still pending", "err", err)
		return
	}
	s.log.Info("published pending late-write marks")
}

// LateMarksPending reports the series whose late-write marks wait for
// Redis. Non-zero for long means Redis is unreachable and flushes of the
// rows behind them are failing.
func (s *Store) LateMarksPending() int {
	if !s.late.deferred {
		return 0
	}
	s.late.mu.Lock()
	defer s.late.mu.Unlock()
	return len(s.late.pending)
}

// publishLate publishes deferred marks. Call it after the rows of every
// earlier write are appended and before they become readable elsewhere.
// On failure the marks stay pending and the caller must not expose rows.
func (s *Store) publishLate(ctx context.Context) error {
	if !s.late.deferred {
		return nil
	}
	s.late.publishMu.Lock()
	defer s.late.publishMu.Unlock()
	s.late.mu.Lock()
	if len(s.late.pending) == 0 {
		s.late.mu.Unlock()
		return nil
	}
	ids := make([]uint64, 0, len(s.late.pending))
	for id := range s.late.pending {
		ids = append(ids, id)
	}
	clear(s.late.pending)
	s.late.mu.Unlock()
	if err := s.late.backend.mark(ctx, ids); err != nil {
		s.late.mu.Lock()
		for _, id := range ids {
			s.late.pending[id] = struct{}{}
		}
		s.late.mu.Unlock()
		return fmt.Errorf("publish late-write marks: %w", err)
	}
	return nil
}

type localMarks struct {
	mu     sync.Mutex
	last   int64
	series map[uint64]int64 // series id → seq of its last late write
	all    int64            // seq of the last invalidate-all
}

func (m *localMarks) seq(context.Context) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last, nil
}

func (m *localMarks) since(_ context.Context, ids []uint64, seq int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.all > seq {
		return true, nil
	}
	for _, id := range ids {
		if m.series[id] > seq {
			return true, nil
		}
	}
	return false, nil
}

func (m *localMarks) mark(_ context.Context, ids []uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.last++
	if len(m.series)+len(ids) > lateMarksMax {
		clear(m.series)
		m.all = m.last
		return nil
	}
	for _, id := range ids {
		m.series[id] = m.last
	}
	return nil
}

func (m *localMarks) invalidateAll(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.last++
	m.all = m.last
	return nil
}

func dedupe(ids []uint64) []uint64 {
	seen := make(map[uint64]struct{}, len(ids))
	out := ids[:0:0]
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}
