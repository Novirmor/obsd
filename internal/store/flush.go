package store

// Flush path: rotation hands hot generations to one lake commit, and the
// commit outcome decides which generations readers take from the lake.

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"strings"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/novirmor/obsd/internal/sqlb"
)

// gcLoop drops hot tables released by queries, so the DROP TABLE round trips
// stay off the query path. Its one-second tick also expires flushed
// generations after hotGrace and retries late-write marks that Redis
// refused (see retryLate).
func (s *Store) gcLoop() {
	defer close(s.gcDone)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.gcStop:
			return
		case <-s.gcReq:
			s.gc(context.Background())
		case <-t.C:
			if s.hotGrace > 0 { // flushed generations expire on their own
				s.gc(context.Background())
			}
			s.retryLate()
		}
	}
}

// FlushRequests fires when any signal's hot buffer exceeds its size budget.
// Every call returns the same channel: the forwarding goroutines start once.
func (s *Store) FlushRequests() <-chan struct{} {
	s.flushReqOnce.Do(func() {
		s.flushReqs = make(chan struct{}, 1)
		for _, sb := range s.signals {
			go func(ch chan struct{}) {
				for range ch {
					select {
					case s.flushReqs <- struct{}{}:
					default:
					}
				}
			}(sb.flushReq)
		}
	})
	return s.flushReqs
}

// rotate hands the current generation to the flusher and installs a fresh
// one. The critical section stays short: dictionaries and the remaining
// appenders (bound to sb.conn; dictionary rows and histograms only, both
// small) close under sb.mu, and the old generation's Arrow buffers are
// materialized afterwards on a pool connection — appends have already
// moved to the new generation and nothing else touches them. The flush
// commit runs after rotate returns and reads the materialized rows.
func (s *Store) rotate(ctx context.Context, sb *signalBuf) (*gen, error) {
	sb.mu.Lock()
	old := sb.cur
	if old.rows == 0 {
		sb.mu.Unlock()
		return nil, nil
	}
	for _, ds := range old.dicts {
		for _, d := range ds {
			if err := d.app.Close(); err != nil {
				sb.mu.Unlock()
				return nil, err
			}
		}
	}
	old.dicts = nil // like old.apps: closed, never appended to again
	for _, app := range old.apps {
		if err := app.Close(); err != nil {
			sb.mu.Unlock()
			return nil, err
		}
	}
	old.apps = nil
	// Closing the appenders flushed their buffered rows. Record the payload
	// estimate before the counter is reset: an oversized log generation is
	// flushed in disjoint row-id ranges so each sort fits memory.
	old.bytes = sb.bytes.Load()
	sb.resetUnflushed()
	sb.bytes.Store(0)
	if err := s.newGen(ctx, sb); err != nil {
		sb.mu.Unlock()
		return old, err
	}
	if sb.wal != nil {
		// Every record of the old generation must land in its own segment:
		// wait until the syncer has written what is queued (no new group
		// can be appended, sb.mu is held), then switch segments.
		sb.walBarrier()
		seg, err := sb.wal.start()
		if err != nil {
			sb.wal.fail(err)
			sb.mu.Unlock()
			return old, fmt.Errorf("wal segment: %w", err)
		}
		sb.cur.walSegs = append(sb.cur.walSegs, seg)
	}
	sb.mu.Unlock()
	if err := s.materializeArrow(sb, old); err != nil {
		return nil, err
	}
	return old, nil
}

// materializeArrow inserts the rotated generation's Arrow buffers on a
// pool connection, outside sb.mu, so appends to the new generation are not
// waiting behind the vectorized insert. On failure the signal stops
// accepting writes: the acknowledged rows are in the WAL for the restart.
func (s *Store) materializeArrow(sb *signalBuf, g *gen) error {
	var conn *sql.Conn
	var ar *duckdb.Arrow
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()
	open := func(what string) error {
		if conn != nil {
			return nil
		}
		var err error
		conn, err = s.DB.Conn(context.Background())
		if err == nil {
			err = conn.Raw(func(dc any) error {
				var err error
				ar, err = duckdb.NewArrowFromConn(dc.(driver.Conn))
				return err
			})
		}
		if err != nil {
			_ = s.failAppenders(sb, err)
			return fmt.Errorf("arrow materialize %s: %w", what, err)
		}
		return nil
	}
	// Dictionary entries first: a row must not be visible before its entry.
	for _, d := range g.dictArrow {
		if len(d.pending) == 0 {
			continue
		}
		if err := open(d.name); err != nil {
			return err
		}
		if err := s.insertDictArrowOn(conn, ar, d); err != nil {
			_ = s.failAppenders(sb, err)
			return err
		}
	}
	g.releaseDictArrow()
	for t, buf := range g.arrow {
		if buf.rows == 0 {
			continue
		}
		if err := open(t.Name); err != nil {
			return err
		}
		if err := s.insertArrowOn(conn, ar, g, t, buf); err != nil {
			_ = s.failAppenders(sb, err)
			return err
		}
	}
	g.arrow = nil
	return nil
}

// Flush moves every non-empty hot generation into the lake in one commit.
func (s *Store) Flush(ctx context.Context) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	start := time.Now()
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := s.resolveCommit(ctx, conn); err != nil {
		return err
	}
	gens, err := s.rotatePending(ctx)
	if err != nil || len(gens) == 0 {
		return err
	}
	return s.flushGensWithRetry(ctx, conn, gens, start)
}

func (s *Store) flushGensWithRetry(ctx context.Context, conn *sql.Conn, gens []*gen, start time.Time) error {
	const maxAttempts = 5
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		// Every earlier local flush is marked by now (flushMu), so pre is at least
		// each marked generation's flushedAt and older than this commit.
		var pre int64
		if err := conn.QueryRowContext(ctx, currentSnapshotSQL).Scan(&pre); err != nil {
			return fmt.Errorf("snapshot before flush: %w", err)
		}
		rows, snap, alreadyMarked, err := s.commitFlushGens(ctx, conn, pre, gens)
		if err == nil {
			if !alreadyMarked {
				s.markFlushed(ctx, pre, snap, gens)
			}
			s.log.Info("flushed hot data", "generations", len(gens), "rows", rows, "snapshot", snap, "took", time.Since(start).Round(time.Millisecond))
			return nil
		}
		if attempt == maxAttempts || !isRetryableFlushConflict(err) || s.hasUnresolved() {
			return err
		}
		s.flushConflicts.Add(1)
		backoff := time.Duration(30*attempt+mrand.IntN(50)) * time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
	}
	return nil
}

func isRetryableFlushConflict(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Transaction conflict") ||
		strings.Contains(msg, "Failed to commit DuckLake transaction") ||
		strings.Contains(msg, "serialization failure") ||
		strings.Contains(msg, "could not serialize access")
}

func (s *Store) hasUnresolved() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unresolved != nil
}

// unresolvedCommit is a flush commit whose outcome is unknown: Commit
// returned an error (the catalog may have committed anyway, e.g. when the
// connection dropped after COMMIT was sent), or the commit succeeded but
// its snapshot id could not be read. Its generations are the first n of
// s.pending. Until resolved, committing stays set, so readers pin pre and see
// those generations from the hot tables only.
type unresolvedCommit struct {
	token string
	pre   int64
	n     int
}

// resolveCommit settles an unresolved flush commit by looking up its token
// in the catalog before anything is committed again. Found: the
// generations are in the lake and are marked flushed. Not found: the
// commit did not happen and they stay pending for this flush. Retrying
// without this check would commit the same rows twice.
func (s *Store) resolveCommit(ctx context.Context, conn *sql.Conn) error {
	_, _, err := s.resolveCommitOutcome(ctx, conn)
	return err
}

func (s *Store) resolveCommitOutcome(ctx context.Context, conn *sql.Conn) (landed bool, snap int64, err error) {
	s.mu.Lock()
	u := s.unresolved
	s.mu.Unlock()
	if u == nil {
		return false, 0, nil
	}
	snap, err = commitSnapshot(ctx, conn, u.pre, u.token)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		s.mu.Lock()
		s.unresolved, s.committing = nil, false
		s.mu.Unlock()
		s.log.Warn("earlier flush commit did not land; retrying its generations", "generations", u.n)
		return false, 0, nil
	case err != nil:
		return false, 0, fmt.Errorf("resolve earlier flush commit: %w", err)
	}
	s.mu.Lock()
	gens := append([]*gen(nil), s.pending[:u.n]...)
	s.mu.Unlock()
	s.markFlushed(ctx, u.pre, snap, gens)
	s.log.Warn("earlier flush commit landed despite its error", "generations", u.n, "snapshot", snap)
	return true, snap, nil
}

// trySettleUnresolved immediately probes the catalog on a fresh connection so
// a rejected or already-landed commit clears s.committing right away instead
// of blocking /internal/v1/hot until the next flush tick.
func (s *Store) trySettleUnresolved(ctx context.Context) (settled, landed bool, snap int64) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	conn, err := s.DB.Conn(rctx)
	if err != nil {
		return false, false, 0
	}
	defer conn.Close()
	ok, sn, err := s.resolveCommitOutcome(rctx, conn)
	if err != nil {
		return false, false, 0
	}
	return true, ok, sn
}

// commitSnapshot returns the snapshot id of the flush commit tagged token.
func commitSnapshot(ctx context.Context, conn *sql.Conn, pre int64, token string) (int64, error) {
	var snap int64
	err := conn.QueryRowContext(ctx, sqlb.Fmt(
		"SELECT snapshot_id FROM %s.ducklake_snapshot_changes WHERE snapshot_id > %s AND commit_message = %s",
		sqlb.Ident(metadataDB), sqlb.Int(pre), sqlb.Str(token)).String()).Scan(&snap)
	return snap, err
}

// markFlushed records that gens (the head of s.pending) are in the lake at
// snap and releases what they held: the backlog, their WAL segments, their
// place in the hot part of the series index.
func (s *Store) markFlushed(ctx context.Context, pre, snap int64, gens []*gen) {
	s.mu.Lock()
	now := time.Now()
	var bytes int64
	for _, g := range gens {
		g.flushedAt, g.flushedT = snap, now
		bytes += g.bytes
	}
	s.pending = s.pending[len(gens):]
	s.committing, s.unresolved = false, nil
	s.mu.Unlock()
	s.backlog.Add(-bytes)
	s.cleanupFlushedWAL(gens)
	s.updateFlushedSeriesIndex(ctx, pre, snap, gens)
	s.gc(ctx)
}

func (s *Store) rotatePending(ctx context.Context) ([]*gen, error) {
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		g, err := s.rotate(ctx, s.signals[sig])
		if err != nil {
			return nil, fmt.Errorf("rotate %s: %w", sig, err)
		}
		if g != nil {
			s.mu.Lock()
			s.pending = append(s.pending, g)
			s.mu.Unlock()
			s.backlog.Add(g.bytes)
		}
	}
	s.mu.Lock()
	gens := append([]*gen(nil), s.pending...)
	s.mu.Unlock()
	return gens, nil
}

func (s *Store) commitFlushGens(ctx context.Context, conn *sql.Conn, pre int64, gens []*gen) (int64, int64, bool, error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, false, err
	}
	// Tag the commit so its snapshot id can be found exactly afterwards:
	// reading current_snapshot() after the commit would return a later id
	// when compaction or another process commits in between, and a too-high
	// flushedAt double counts for readers pinned in that gap.
	token := "flush-" + rand.Text()
	// The commit also names the WAL segments it makes durable in the lake.
	var segs []string
	for _, g := range gens {
		segs = append(segs, g.walSegs...)
	}
	tag := sqlb.Fmt("CALL lake.set_commit_message('obsd', %s)", sqlb.Str(token))
	if len(segs) > 0 {
		tag = sqlb.Fmt("CALL lake.set_commit_message('obsd', %s, extra_info => %s)", sqlb.Str(token), sqlb.Str(walCommitInfo(s.walNode, segs)))
	}
	if _, err := tx.ExecContext(ctx, tag.String()); err != nil {
		tx.Rollback()
		return 0, 0, false, fmt.Errorf("tag flush commit: %w", err)
	}
	var rows int64
	for _, g := range gens {
		for _, t := range orderedTables(g) {
			if err := s.flushTable(ctx, tx, g, t); err != nil {
				tx.Rollback()
				return 0, 0, false, fmt.Errorf("flush %s: %w", t.Name, err)
			}
		}
		rows += g.rows
	}
	// The rows become readable through the lake at commit: their late-write
	// marks go first. (Rotation closed the appenders, so every row of these
	// generations is appended.)
	if err := s.publishLate(ctx); err != nil {
		tx.Rollback()
		return 0, 0, false, err
	}
	// From here until the generations are marked, a query could pin the new
	// snapshot while they still look unflushed. committing makes Acquire pin
	// pre instead; the commit itself runs without s.mu.
	s.mu.Lock()
	s.committing, s.preCommit = true, pre
	s.mu.Unlock()
	if flushBeforeCommit != nil {
		err = flushBeforeCommit(tx)
	} else {
		err = tx.Commit()
	}
	if flushCommitted != nil {
		err = flushCommitted(err)
	}
	if err != nil {
		s.setUnresolved(token, pre, len(gens))
		if isRetryableFlushConflict(err) {
			if settled, landed, snap := s.trySettleUnresolved(ctx); settled && landed {
				return rows, snap, true, nil
			}
		}
		return 0, 0, false, fmt.Errorf("flush commit (outcome unknown, resolved by the next flush): %w", err)
	}
	snap, err := commitSnapshot(ctx, conn, pre, token)
	if err != nil {
		s.setUnresolved(token, pre, len(gens))
		if settled, landed, rsnap := s.trySettleUnresolved(ctx); settled && landed {
			return rows, rsnap, true, nil
		}
		return 0, 0, false, fmt.Errorf("read snapshot after flush (resolved by the next flush): %w", err)
	}
	return rows, snap, false, nil
}

func (s *Store) setUnresolved(token string, pre int64, n int) {
	s.mu.Lock()
	s.unresolved = &unresolvedCommit{token: token, pre: pre, n: n}
	s.mu.Unlock()
}

func (s *Store) cleanupFlushedWAL(gens []*gen) {
	// The catalog now names these segments; replay would skip them, so a
	// removal that fails or never happens only costs disk/memory until restart.
	for _, g := range gens {
		sb := s.signals[g.signal]
		if sb == nil || sb.wal == nil {
			continue
		}
		for _, seg := range g.walSegs {
			if err := sb.wal.removeSegment(seg); err != nil {
				s.log.Warn("remove wal segment", "signal", g.signal, "segment", seg, "err", err)
			}
		}
	}
}

func (s *Store) updateFlushedSeriesIndex(ctx context.Context, pre, snap int64, gens []*gen) {
	// Move the flushed series into the lake part of the index here, off the
	// query path; a reader pinned past it would otherwise catch up itself.
	// With no foreign commit in between this needs no catalog query.
	var flushed []seriesRow
	for _, g := range gens {
		g.seriesMu.RLock()
		flushed = append(flushed, g.series...)
		g.seriesMu.RUnlock()
	}
	if !s.series.advanceLocal(pre, snap, flushed) {
		if err := s.series.catchUp(ctx, s.DB, snap); err != nil {
			s.log.Warn("series index refresh after flush", "err", err)
		}
	}
}

// flushBeforeCommit is a test hook that replaces tx.Commit when set, e.g. to
// roll back and simulate an optimistic concurrency conflict in the catalog.
var flushBeforeCommit func(*sql.Tx) error

// flushCommitted is a test hook run right after a flush commit, before the
// flush resolves its snapshot id. It gets the commit's error and returns
// the one the flush acts on, so a test can fake an ambiguous commit.
var flushCommitted func(error) error

// gc drops flushed generations no query references anymore.
func (s *Store) gc(ctx context.Context) {
	s.mu.Lock()
	var drop []*gen
	keep := s.live[:0]
	for _, g := range s.live {
		if g.flushedAt != 0 && g.refs == 0 && (s.hotGrace == 0 || time.Since(g.flushedT) >= s.hotGrace) {
			drop = append(drop, g)
			s.droppedUpTo = max(s.droppedUpTo, g.flushedAt)
			continue
		}
		keep = append(keep, g)
	}
	s.live = keep
	s.mu.Unlock()
	for _, g := range drop {
		var tables []string
		for t, name := range g.names {
			tables = append(tables, name)
			for _, c := range t.dictColumns() {
				tables = append(tables, dictName(name, c.Name))
			}
		}
		for _, name := range tables {
			if _, err := s.DB.ExecContext(ctx, dropHotSQL(name).String()); err != nil {
				s.log.Warn("drop hot table", "table", name, "err", err)
			}
		}
	}
}

// dropHotSQL drops a hot or dictionary table, if it still exists.
func dropHotSQL(name string) sqlb.SQL {
	return sqlb.Fmt("DROP TABLE IF EXISTS memory.main.%s", sqlb.Ident(name))
}
