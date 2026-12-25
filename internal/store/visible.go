package store

import (
	"fmt"
	"slices"
)

// Making appended rows visible to queries, and what happens when that fails.

// flushAppenders makes buffered rows visible: dictionaries first, then the
// tables in flush order (metrics_series before metrics_samples), so a
// reader between two appender flushes may see an entry without its rows,
// never rows without their entry. Caller holds sb.mu.
func (s *Store) flushAppenders(sb *signalBuf) error {
	if !sb.dirty.Load() {
		return nil
	}
	g := sb.cur
	ordered := orderedTables(g)
	for _, t := range ordered {
		for _, d := range g.dicts[t] {
			if d.arrow != nil {
				if err := s.flushVia(sb.conn, sb.arrow, d.arrow, d.app); err != nil {
					return s.failAppenders(sb, err)
				}
			}
			if err := d.app.Flush(); err != nil {
				return s.failAppenders(sb, fmt.Errorf("append flush %s: %w", d.name, err))
			}
		}
	}
	for _, t := range ordered {
		if buf := g.arrow[t]; buf != nil {
			if err := s.insertArrowOn(sb.conn, sb.arrow, g, t, buf); err != nil {
				return s.failAppenders(sb, err)
			}
			continue
		}
		if err := g.apps[t].Flush(); err != nil {
			return s.failAppenders(sb, fmt.Errorf("append flush %s: %w", t.Name, err))
		}
	}
	sb.resetUnflushed()
	sb.appenderFlushes.Add(1)
	return nil
}

// failAppenders handles an appender flush error. Acknowledged rows may be
// partly lost, so the signal stops accepting writes instead of carrying on
// with a hole; the error is logged and returned to every later request.
func (s *Store) failAppenders(sb *signalBuf, err error) error {
	sb.failRows(err)
	sb.dirty.Store(false)
	s.log.Error("hot buffer failed", "signal", sb.name, "err", err)
	return sb.failed
}

// failRows marks the signal unusable for writes and reads. Caller holds sb.mu.
func (sb *signalBuf) failRows(err error) {
	failed := fmt.Errorf("hot buffer %s unusable: %w", sb.name, err)
	sb.failed = failed
	sb.lostRows.Store(&failed)
}

// resetUnflushed records that the buffered rows are visible.
func (sb *signalBuf) resetUnflushed() {
	sb.unflushedRows = 0
	sb.dirty.Store(false)
}

// makeVisible flushes the buffered rows of the given signals (all of them
// when none is named), so a snapshot sees every acknowledged write. A
// query names only the signal it reads: a metrics query does not pay for
// flushing logs and traces inside its critical path.
//
// It fails when a signal has lost acknowledged rows: a query would otherwise
// return an incomplete result without saying so. A restart recovers the rows
// from the WAL (see Failed).
func (s *Store) makeVisible(signals ...string) error {
	for _, sb := range s.signals {
		if len(signals) > 0 && !slices.Contains(signals, sb.name) {
			continue
		}
		if sb.dirty.Load() {
			sb.mu.Lock()
			err := s.flushAppenders(sb)
			sb.mu.Unlock()
			if err != nil {
				return err
			}
		}
		if err := sb.lostRows.Load(); err != nil {
			return *err
		}
	}
	return nil
}

// WriteGroups reports, per signal, write groups, the requests they carried
// and the appender flushes that made them visible.
func (s *Store) WriteGroups() map[string][3]int64 {
	out := map[string][3]int64{}
	for k, sb := range s.signals {
		out[k] = [3]int64{sb.groups.Load(), sb.grouped.Load(), sb.appenderFlushes.Load()}
	}
	return out
}

// WALReplay reports, per signal, what WAL recovery replayed at open: rows
// replayed, bytes skipped at a torn tail, and 1 when either happened (an
// unclean shutdown) else 0.
func (s *Store) WALReplay() map[string][3]int64 {
	out := make(map[string][3]int64, len(s.walReplay))
	for k, v := range s.walReplay {
		out[k] = v
	}
	return out
}

// Failed reports a signal whose hot buffer stopped accepting writes (an
// appender or WAL failure). It stays failed until the process restarts:
// health checks use it so an orchestrator restarts the process, and WAL
// replay recovers the acknowledged writes.
func (s *Store) Failed() error {
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		sb := s.signals[sig]
		sb.mu.Lock()
		err := sb.failed
		if err == nil && sb.wal != nil {
			err = sb.wal.failure()
		}
		sb.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// Backlog reports the estimated bytes of rotated generations waiting for a
// lake commit, and the limit past which writes are refused (0: none).
func (s *Store) Backlog() (bytes, limit int64) { return s.backlog.Load(), s.backlogMax }

// HotBytes reports the approximate bytes buffered per signal.
func (s *Store) HotBytes() map[string]int64 {
	out := map[string]int64{}
	for k, sb := range s.signals {
		out[k] = sb.bytes.Load()
	}
	return out
}
