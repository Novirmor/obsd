package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/novirmor/obsd/internal/sqlb"
)

// Retention returns the retention period for a signal.
func (s *Store) Retention(signal string) time.Duration {
	switch signal {
	case SignalMetrics:
		return s.cfg.Retain.Metrics
	case SignalLogs:
		return s.cfg.Retain.Logs
	case SignalTraces:
		return s.cfg.Retain.Traces
	}
	return 0
}

// ApplyRetention deletes rows older than each signal's retention. Whole
// expired files are dropped by DuckLake; files straddling the cutoff get
// delete files that compaction later folds in.
func (s *Store) ApplyRetention(ctx context.Context, now time.Time) error {
	// Deleting old rows changes already computed query points.
	defer s.InvalidateCached()
	for _, t := range AllTables {
		ret := s.Retention(t.Signal)
		if ret <= 0 {
			continue
		}
		cutoff := now.Add(-ret).UTC()
		if t == MetricsSeries {
			s.series.prune(epochDay(cutoff))
		}
		var q sqlb.SQL
		if t.DayCol {
			// Keep the whole day that still overlaps the window.
			q = sqlb.Fmt("DELETE FROM lake.%s WHERE %s < DATE %s", t.ident(), t.timeCol(), sqlb.Str(cutoff.Format("2006-01-02")))
		} else {
			q = sqlb.Fmt("DELETE FROM lake.%s WHERE %s < TIMESTAMP %s", t.ident(), t.timeCol(), sqlb.Str(cutoff.Format("2006-01-02 15:04:05.000000")))
		}
		res, err := s.DB.ExecContext(ctx, q.String())
		if err != nil {
			return fmt.Errorf("retention %s: %w", t.Name, err)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			s.log.Info("retention deleted rows", "table", t.Name, "rows", n, "cutoff", cutoff)
		}
	}
	return nil
}

// Compact merges small adjacent files, rewrites files with many deletes,
// expires old snapshots and removes files no snapshot references.
func (s *Store) Compact(ctx context.Context, now time.Time) error {
	s.lakeFilesMu.Lock()
	defer s.lakeFilesMu.Unlock()
	c := s.cfg.Compact
	var steps []sqlb.SQL
	// Merging writes new files before the old ones can go, so an almost full
	// disk only gets the steps that free space.
	if !s.disk.low.Load() {
		steps = append(steps, sqlb.Fmt("CALL ducklake_merge_adjacent_files('lake')"),
			sqlb.Fmt("CALL ducklake_rewrite_data_files('lake')"))
	}
	if c.SnapshotMaxAge > 0 {
		steps = append(steps, sqlb.Fmt("CALL ducklake_expire_snapshots('lake', older_than => TIMESTAMPTZ %s)",
			sqlb.Str(now.Add(-c.SnapshotMaxAge).UTC().Format(time.RFC3339))))
	}
	if c.CleanupMinAge > 0 {
		steps = append(steps, sqlb.Fmt("CALL ducklake_cleanup_old_files('lake', older_than => TIMESTAMPTZ %s)",
			sqlb.Str(now.Add(-c.CleanupMinAge).UTC().Format(time.RFC3339))))
	}
	start := time.Now()
	for _, q := range steps {
		rows, err := s.DB.QueryContext(ctx, q.String())
		if err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
		n, err := countRows(rows)
		if err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
		s.log.Debug("maintenance step", "step", q, "rows", n)
	}
	s.log.Info("lake maintenance done", "took", time.Since(start).Round(time.Millisecond))
	return nil
}

func countRows(rows *sql.Rows) (n int, err error) {
	defer rows.Close()
	for rows.Next() {
		n++
	}
	return n, rows.Err()
}

// Stats reports per-table file counts and sizes in the current snapshot.
type TableStats struct {
	Table string `json:"table"`
	Files int64  `json:"files"`
	Bytes int64  `json:"bytes"`
	Rows  int64  `json:"rows"`
}

func (s *Store) Stats(ctx context.Context) ([]TableStats, error) {
	var out []TableStats
	for _, t := range AllTables {
		st := TableStats{Table: t.Name}
		err := s.DB.QueryRowContext(ctx, sqlb.Fmt(
			"SELECT count(*), coalesce(sum(data_file_size_bytes),0) FROM ducklake_list_files('lake', %s)", sqlb.Str(t.Name)).String()).Scan(&st.Files, &st.Bytes)
		if err != nil {
			return nil, err
		}
		if err := s.DB.QueryRowContext(ctx, sqlb.Fmt("SELECT count(*) FROM lake.%s", t.ident()).String()).Scan(&st.Rows); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, nil
}

// HotRows reports rows buffered (not yet flushed) per signal.
func (s *Store) HotRows() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int64{}
	for _, g := range s.live {
		if g.flushedAt == 0 {
			out[g.signal] += g.rows
		}
	}
	return out
}
