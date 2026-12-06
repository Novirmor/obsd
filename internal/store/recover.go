package store

// WAL recovery at start-up: replay the segments no lake commit names.

import (
	"context"
	"fmt"
	"os"
)

// recoverWAL replays the segments no lake commit names into the first
// generations, which take them over, and opens a fresh segment per signal.
func (s *Store) recoverWAL(ctx context.Context) error {
	done, err := committedSegments(ctx, s.DB, s.walNode)
	if err != nil {
		return err
	}
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		if err := s.recoverSignalWAL(sig, done); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) recoverSignalWAL(sig string, done map[string]bool) error {
	sb := s.signals[sig]
	lw, ok := sb.wal.(*walWriter)
	if !ok {
		return nil
	}
	segs, err := listSegments(lw.dir)
	if err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	tables := make(map[string]*Table, len(sb.tables))
	for _, t := range sb.tables {
		tables[t.Name] = t
	}
	g := sb.cur
	var replayed, torn int64
	for _, seg := range segs {
		rows, skipped, err := s.replayWALSegment(sb, lw, g, tables, seg, done)
		if err != nil {
			return err
		}
		replayed += rows
		torn += skipped
	}
	var unclean int64
	if replayed > 0 || torn > 0 {
		unclean = 1
	}
	s.walReplay[sig] = [3]int64{replayed, torn, unclean}
	if err := s.flushAppenders(sb); err != nil {
		return err
	}
	seg, err := lw.start()
	if err != nil {
		return err
	}
	g.walSegs = append(g.walSegs, seg)
	return nil
}

func (s *Store) replayWALSegment(sb *signalBuf, lw *walWriter, g *gen, tables map[string]*Table, seg string, done map[string]bool) (int64, int64, error) {
	path := lw.path(seg)
	if done[seg] {
		if err := os.Remove(path); err != nil {
			return 0, 0, fmt.Errorf("wal: %w", err)
		}
		return 0, 0, nil
	}
	var rows int64
	skipped, err := readSegment(path, tables, func(b *Batch) error {
		// A request the current validation refuses (written before a check
		// existed, e.g. invalid UTF-8) would fail the signal at the first
		// materialization and again on every restart: drop it instead.
		if err := validateBatch(sb, b); err != nil {
			s.log.Warn("wal: dropping a record that fails validation", "signal", sb.name, "segment", seg, "err", err)
			return nil
		}
		n, err := s.appendBatch(sb, g, b)
		if err != nil {
			return err
		}
		g.rows += n
		rows += n
		sb.bytes.Add(b.Bytes)
		sb.unflushedRows += n
		sb.dirty.Store(true)
		if sb.unflushedRows >= s.appendFlushRows {
			return s.flushAppenders(sb)
		}
		return nil
	})
	if err != nil {
		return 0, 0, fmt.Errorf("wal replay %s: %w", path, err)
	}
	if skipped > 0 {
		// The replayed part goes to the lake and the segment is removed
		// after the flush like any other. Keep a copy: past a crash the
		// tail is the unacknowledged write, but if the damage is elsewhere
		// (bad disk) the skipped bytes may hold acknowledged writes.
		kept := path + ".torn"
		if err := copyFile(path, kept); err != nil {
			s.log.Error("keep torn wal segment", "segment", seg, "err", err)
			kept = ""
		}
		s.log.Warn("wal segment has a torn tail", "signal", sb.name, "segment", seg, "skipped_bytes", skipped, "copy", kept)
	}
	s.log.Info("replayed wal segment", "signal", sb.name, "segment", seg, "rows", rows)
	g.walSegs = append(g.walSegs, seg)
	return rows, skipped, nil
}
