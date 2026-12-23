package store

// Oversized log flushes are split into disjoint row-id ranges inside the
// one tagged DuckLake transaction. A 4 KiB-line burst can outgrow the
// configured DuckDB memory limit while a single ORDER BY sorts the whole
// generation; each range then sorts about two hot targets' worth of rows.
// Ranges are disjoint and cover every row, so the committed snapshot is
// exactly the whole generation. Below four times hot_max_bytes the single
// INSERT is kept: on the normal workload the Parquet file count is
// unchanged.

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/novirmor/obsd/internal/sqlb"
)

// flushRangeHook lets tests fail one range; nil in production.
var flushRangeHook func(t *Table, lo, hi int64) error

func (s *Store) flushTable(ctx context.Context, tx *sql.Tx, g *gen, t *Table) error {
	name := g.names[t]
	hotMax := int64(s.cfg.Ingest.HotMaxBytes)
	if t == Logs && hotMax > 0 && g.bytes > 4*hotMax {
		return s.flushOversizedLogs(ctx, tx, g, hotMax)
	}
	q := sqlb.Fmt("INSERT INTO lake.%s (%s) SELECT %s FROM %s ORDER BY %s",
		t.ident(), t.lakeProjection(), t.hotProjection(), t.hotSource(name), t.sortBy())
	if len(t.Derive) > 0 {
		q = t.derivedFlushSQL(name)
	}
	_, err := tx.ExecContext(ctx, q.String())
	return err
}

// derivedFlushSQL flushes a table whose metric_name comes from a table
// flushed earlier in this transaction (metrics_series), deduplicated per
// series_id: the series table holds one row per series per DAY and the join
// must stay 1:1 with the sample rows.
//
// The rows come out in SortBy order (tenant, metric name, series, time), but
// the sort compares one integer instead of two text columns: the series of
// this generation are ranked first, and the rows then sort by (rank, ts).
func (t *Table) derivedFlushSQL(hot string) sqlb.SQL {
	return sqlb.Fmt("INSERT INTO lake.%s (%s) SELECT %s FROM memory.main.%s h LEFT JOIN ("+
		"SELECT k.tenant_id, k.series_id, n.metric_name, row_number() OVER (ORDER BY k.tenant_id, n.metric_name, k.series_id) AS series_rank "+
		"FROM (SELECT DISTINCT tenant_id, series_id FROM memory.main.%s) k "+
		"LEFT JOIN (SELECT series_id, any_value(metric_name) AS metric_name FROM lake.metrics_series GROUP BY series_id) n ON n.series_id = k.series_id"+
		") s ON s.series_id = h.series_id AND s.tenant_id = h.tenant_id ORDER BY s.series_rank, h.ts",
		t.ident(), t.lakeProjection(), t.hotDerivedSelect(), sqlb.Ident(hot), sqlb.Ident(hot))
}

func (s *Store) flushOversizedLogs(ctx context.Context, tx *sql.Tx, g *gen, hotMax int64) error {
	name := g.names[Logs]
	var lo, hi sql.NullInt64
	if err := tx.QueryRowContext(ctx,
		sqlb.Fmt("SELECT min(rowid), max(rowid) FROM memory.main.%s", sqlb.Ident(name)).String()).Scan(&lo, &hi); err != nil {
		return fmt.Errorf("rowid bounds: %w", err)
	}
	if !lo.Valid || !hi.Valid || hi.Int64 < lo.Int64 {
		return nil
	}
	// About two hot targets of payload per sort.
	ranges := int((g.bytes + 2*hotMax - 1) / (2 * hotMax))
	if ranges < 1 {
		ranges = 1
	}
	if int64(ranges) > g.rows {
		ranges = int(g.rows)
	}
	if ranges > 4096 {
		ranges = 4096
	}
	span := (hi.Int64 - lo.Int64 + 1 + int64(ranges) - 1) / int64(ranges)
	s.log.Info("splitting oversized log flush", "rows", g.rows, "bytes", g.bytes,
		"hot_max_bytes", hotMax, "ranges", ranges)
	for i := 0; i < ranges; i++ {
		from := lo.Int64 + span*int64(i)
		to := from + span - 1
		if i == ranges-1 || to > hi.Int64 {
			to = hi.Int64
		}
		if from > hi.Int64 {
			break
		}
		if flushRangeHook != nil {
			if err := flushRangeHook(Logs, from, to); err != nil {
				return err
			}
		}
		q := sqlb.Fmt("INSERT INTO lake.%s (%s) SELECT %s FROM %s WHERE h.rowid BETWEEN %s AND %s ORDER BY %s",
			Logs.ident(), Logs.lakeProjection(), Logs.hotProjection(), Logs.hotSource(name), sqlb.Int(from), sqlb.Int(to), Logs.sortBy())
		if _, err := tx.ExecContext(ctx, q.String()); err != nil {
			return fmt.Errorf("range %d [%d,%d]: %w", i, from, to, err)
		}
	}
	return nil
}
