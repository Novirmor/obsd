package store

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	"github.com/novirmor/obsd/internal/sqlb"
)

// Hot-only reads. A query whose time window starts after the newest
// timestamp in the lake needs no lake scan: everything it can match is in
// the snapshot's hot generations. Leaving the lake out of the relation
// saves DuckDB the catalog round trips and Parquet planning, the fixed
// cost of a "last few minutes" panel or a freshness probe.
//
// The bound comes from DuckLake's table column stats. They describe the
// current catalog, not a pinned version, so they are used only when read
// together with that very version: a later commit (even a delete that
// lowers the max) can then not mislead a snapshot pinned before it.

// timeColumns are the lake time columns that FromSince bounds on.
var timeColumns = map[*Table]string{MetricsSamples: "ts", MetricsHistograms: "ts", Logs: "ts", Spans: "start_ts"}

type lakeBounds struct {
	mu      sync.Mutex
	version int64            // catalog version the bounds were read at
	maxNs   map[string]int64 // table → max of its time column; absent: no rows
	ok      bool
}

// boundsSQL reads the catalog version and the time-column maxima in one
// statement, so both describe the same catalog state.
var boundsSQL = sqlb.Fmt(`SELECT (SELECT max(snapshot_id) FROM %s.ducklake_snapshot), t.table_name, c.column_name, s.max_value
	FROM %s.ducklake_table_column_stats s
	JOIN %s.ducklake_table t ON t.table_id = s.table_id AND t.end_snapshot IS NULL
	JOIN %s.ducklake_column c ON c.table_id = s.table_id AND c.column_id = s.column_id AND c.end_snapshot IS NULL
	WHERE c.column_name IN ('ts', 'start_ts')`, sqlb.Ident(metadataDB), sqlb.Ident(metadataDB), sqlb.Ident(metadataDB), sqlb.Ident(metadataDB)).String()

// readBounds reads the rows of boundsSQL: the snapshot version and the newest
// time per table.
func readBounds(rows *sql.Rows) (version int64, maxNs map[string]int64, err error) {
	defer rows.Close()
	maxNs = map[string]int64{}
	for rows.Next() {
		var tbl, c string
		var mv *string
		if err := rows.Scan(&version, &tbl, &c, &mv); err != nil {
			return 0, nil, err
		}
		if mv == nil || timeColumnByName[tbl] != c {
			continue
		}
		ns, err := parseStatTime(*mv)
		if err != nil {
			return 0, nil, err
		}
		maxNs[tbl] = ns
	}
	return version, maxNs, rows.Err()
}

// lakeMax returns the max of t's time column in the lake at version v
// (present=false: the lake has no rows), or ok=false when it is unknown.
func (s *Store) lakeMax(ctx context.Context, t *Table, v int64) (maxNs int64, present, ok bool) {
	col := timeColumns[t]
	if col == "" {
		return 0, false, false
	}
	b := &s.bounds
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.ok || b.version != v {
		b.ok = false
		rows, err := s.DB.QueryContext(ctx, boundsSQL)
		if err != nil {
			return 0, false, false
		}
		version, maxNs, err := readBounds(rows)
		if err != nil {
			return 0, false, false
		}
		if version == 0 { // no stats rows: read the version alone
			if err := s.DB.QueryRowContext(ctx, currentSnapshotSQL).Scan(&version); err != nil {
				return 0, false, false
			}
		}
		b.version, b.maxNs, b.ok = version, maxNs, true
	}
	if b.version != v {
		return 0, false, false
	}
	maxNs, present = b.maxNs[t.Name]
	return maxNs, present, true
}

var timeColumnByName = func() map[string]string {
	m := map[string]string{}
	for t, c := range timeColumns {
		m[t.Name] = c
	}
	return m
}()

func parseStatTime(v string) (int64, error) {
	for _, layout := range []string{"2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05.999999999-07", "2006-01-02 15:04:05.999999999-07:00"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t.UnixNano(), nil
		}
	}
	return 0, fmt.Errorf("lake stat time %q", v)
}

// lakeNeeded reports whether rows of t with time >= fromNs may be in the
// lake at this snapshot. Unknown bounds keep the lake.
func (sn *Snapshot) lakeNeeded(ctx context.Context, t *Table, fromNs int64) bool {
	maxNs, present, ok := sn.s.lakeMax(ctx, t, sn.Version)
	if !ok {
		return true
	}
	return present && maxNs >= fromNs
}

// FromSince is From for a reader that only wants rows with t's time column
// >= fromNs (and filters on it itself): when the lake cannot hold such
// rows, the relation is the hot generations alone.
//
// f narrows the rows fetched from the ingesters in split mode; the caller
// must still apply its full predicate.
func (sn *Snapshot) FromSince(ctx context.Context, t *Table, fromNs int64, f RemoteFilter, cols ...string) sqlb.SQL {
	if sn.lakeNeeded(ctx, t, fromNs) {
		return sn.From(ctx, t, cols...)
	}
	parts := sn.hotParts(ctx, t, fromNs, f, cols)
	if len(parts) == 0 {
		return sn.From(ctx, t, cols...)
	}
	sn.s.hotOnly.Add(1)
	return sqlb.Fmt("(%s)", sqlb.Join(parts, " UNION ALL "))
}

// SampleValuesByIDSince is SampleValuesByID for rows with ts >= fromNs.
func (sn *Snapshot) SampleValuesByIDSince(ctx context.Context, lakePredicate sqlb.SQL, fromNs int64, f RemoteFilter) sqlb.SQL {
	if sn.lakeNeeded(ctx, MetricsSamples, fromNs) {
		return sn.sampleValuesByID(ctx, lakePredicate, fromNs, f)
	}
	parts := sn.rawHotSampleParts()
	f.Raw = true // only the value columns are read
	parts = append(parts, sn.remoteParts(ctx, MetricsSamples, fromNs, sampleValueCols, f)...)
	if len(parts) == 0 {
		return sn.SampleValuesByID(ctx, lakePredicate)
	}
	sn.s.hotOnly.Add(1)
	return sqlb.Fmt("(%s)", sqlb.Join(parts, " UNION ALL "))
}

// rawHotSampleParts selects the value columns of each local hot
// metrics_samples table, without the metric_name join.
func (sn *Snapshot) rawHotSampleParts() []sqlb.SQL {
	var parts []sqlb.SQL
	for _, g := range sn.gens {
		if name, ok := g.names[MetricsSamples]; ok {
			parts = append(parts, sqlb.Fmt("SELECT %s FROM memory.main.%s", sampleValueCols, sqlb.Ident(name)))
		}
	}
	return parts
}

// HotOnlyReads counts relations built without the lake.
func (s *Store) HotOnlyReads() int64 { return s.hotOnly.Load() }
