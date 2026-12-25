package store

// Read path: a Snapshot pins one lake version plus the hot generations
// that version does not contain.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/novirmor/obsd/internal/sqlb"
)

// Snapshot is a consistent read view: a pinned lake version plus the hot
// generations not contained in it.
type Snapshot struct {
	s         *Store
	Version   int64
	gens      []*gen
	seriesRel sqlb.SQL
	once      sync.Once

	remoteMu sync.Mutex
	remote   map[remoteKey]*remoteRel // fetched remote hot data, see remotehot.go
	warnings []string
}

// Warnings returns any non-fatal read warnings (such as partial hot reads when
// an ingester remained unreachable past OBSD_HOT_READ_WAIT).
func (sn *Snapshot) Warnings() []string {
	sn.remoteMu.Lock()
	defer sn.remoteMu.Unlock()
	if len(sn.warnings) == 0 {
		return nil
	}
	return append([]string(nil), sn.warnings...)
}

func (sn *Snapshot) addWarning(w string) {
	if w == "" {
		return
	}
	if !slices.Contains(sn.warnings, w) {
		sn.warnings = append(sn.warnings, w)
	}
}

// Acquire pins a read view. Callers must Release it.
//
// The catalog read runs before taking s.mu. Any version read then is safe to
// pin once s.mu is held: generations whose flush finished carry their
// snapshot in flushedAt, and a flush still committing is covered by pinning
// preCommit (see Store.committing).
// Acquire pins a lake snapshot and the hot generations the snapshot does
// not contain. The named signals are made visible first (all when none is
// named): a query names the signal it reads, so it does not pay for
// flushing the others inside its critical path.
func (s *Store) Acquire(ctx context.Context, signals ...string) (*Snapshot, error) {
	if err := s.makeVisible(signals...); err != nil {
		return nil, err
	}
	if err := s.publishLate(ctx); err != nil { // before local readers see the rows
		return nil, err
	}
	var orphansPending bool
	if s.cluster != nil && s.cfg.HasRole("query") && !s.cfg.HasRole("ingest") {
		orphansPending = s.waitForOrphans(ctx)
		if orphansPending && s.hotReadStrict {
			return nil, errors.New("partial hot read: orphaned ingester WAL takeover did not finish within OBSD_HOT_READ_WAIT")
		}
	}
	var v int64
	if err := s.DB.QueryRowContext(ctx, currentSnapshotSQL).Scan(&v); err != nil {
		return nil, fmt.Errorf("current snapshot: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.committing && v > s.preCommit {
		v = s.preCommit
	}
	sn := &Snapshot{s: s, Version: v}
	if orphansPending {
		s.hotReadPartial.Add(1)
		sn.addWarning("partial hot read: orphaned ingester WAL takeover still pending")
	}
	for _, g := range s.live {
		if g.flushedAt == 0 || g.flushedAt > v {
			g.refs++
			sn.gens = append(sn.gens, g)
		}
	}
	return sn, nil
}

func (sn *Snapshot) Release() {
	sn.once.Do(func() {
		s := sn.s
		sn.dropRemote()
		s.mu.Lock()
		droppable := false
		for _, g := range sn.gens {
			g.refs--
			droppable = droppable || (g.refs == 0 && g.flushedAt != 0)
		}
		s.mu.Unlock()
		if droppable {
			select {
			case s.gcReq <- struct{}{}:
			default: // a gc pass is already queued
			}
		}
	})
}

// SampleValuesByID is the narrow projection for a reader that has already
// resolved the series IDs (and tenant) from this snapshot's series index.
// Committed rows can still prune on metric_name. Hot rows need no name
// lookup or join; the caller must constrain tenant and series IDs.
func (sn *Snapshot) SampleValuesByID(ctx context.Context, lakePredicate sqlb.SQL) sqlb.SQL {
	return sn.sampleValuesByID(context.Background(), lakePredicate, math.MinInt64, RemoteFilter{})
}

// sampleValueCols are the columns SampleValuesByID reads.
var sampleValueCols = sqlb.Fmt("tenant_id, series_id, ts, value")

func (sn *Snapshot) sampleValuesByID(ctx context.Context, lakePredicate sqlb.SQL, fromNs int64, f RemoteFilter) sqlb.SQL {
	f.Raw = true // only the value columns are read
	// Fetch remote hot parts first so any wait-and-retry takeover updates
	// sn.Version before formatting the lake AT (VERSION => ...) scan.
	remote := sn.remoteParts(ctx, MetricsSamples, fromNs, sampleValueCols, f)
	sn.remoteMu.Lock()
	ver := sn.Version
	sn.remoteMu.Unlock()
	parts := []sqlb.SQL{sqlb.Fmt("(SELECT %s FROM lake.metrics_samples AT (VERSION => %s) WHERE %s", sampleValueCols, sqlb.Int(ver), lakePredicate)}
	for _, g := range sn.gens {
		if name, ok := g.names[MetricsSamples]; ok {
			parts = append(parts, sqlb.Fmt(" UNION ALL SELECT %s FROM memory.main.%s", sampleValueCols, sqlb.Ident(name)))
		}
	}
	for _, p := range remote {
		parts = append(parts, sqlb.Fmt(" UNION ALL %s", p))
	}
	parts = append(parts, sqlb.Fmt(")"))
	return sqlb.Concat(parts...)
}

// From returns a parenthesized relation over lake + hot data for t. Naming
// the columns the caller reads leaves the others, and the dictionary joins
// behind them, out of the statement: DuckDB plans it faster.
func (sn *Snapshot) From(ctx context.Context, t *Table, cols ...string) sqlb.SQL {
	return sn.lakeAndHot(t, cols, sn.hotParts(ctx, t, math.MinInt64, RemoteFilter{}, cols))
}

// FromWithFilter is From with the remote hot parts narrowed by f and a lower
// time bound. The lake scan is always included; callers add their own time
// predicates. It lets a querier fetch only the ingesters' rows it needs
// without reading the lake per request.
func (sn *Snapshot) FromWithFilter(ctx context.Context, t *Table, fromNs int64, f RemoteFilter) sqlb.SQL {
	return sn.lakeAndHot(t, nil, sn.hotParts(ctx, t, fromNs, f, nil))
}

// lakeAndHot is (lake scan of t at the pinned version UNION ALL each hot part).
func (sn *Snapshot) lakeAndHot(t *Table, cols []string, hot []sqlb.SQL) sqlb.SQL {
	sn.remoteMu.Lock()
	ver := sn.Version
	sn.remoteMu.Unlock()
	parts := make([]sqlb.SQL, 0, len(hot)+2)
	parts = append(parts, sqlb.Fmt("(SELECT %s FROM lake.%s AT (VERSION => %s)", t.only(cols).lakeProjection(), t.ident(), sqlb.Int(ver)))
	for _, p := range hot {
		parts = append(parts, sqlb.Fmt(" UNION ALL %s", p))
	}
	parts = append(parts, sqlb.Fmt(")"))
	return sqlb.Concat(parts...)
}

// Store returns the store that owns this snapshot, for query adapters that
// need a database handle.
func (sn *Snapshot) Store() *Store { return sn.s }

// hotParts are the SELECTs over t's hot tables in this snapshot, local and
// (in a querier) the ingesters' rows with time >= fromNs. A failed remote
// fetch becomes a part that fails the query when it runs: rows must never
// silently go missing.
func (sn *Snapshot) hotParts(ctx context.Context, t *Table, fromNs int64, f RemoteFilter, cols []string) []sqlb.SQL {
	read, remoteCols := t.only(cols), sqlb.Fmt("*")
	if len(cols) > 0 {
		remoteCols = read.lakeProjection()
	}
	out := sn.remoteParts(ctx, t, fromNs, remoteCols, f)
	for _, g := range sn.gens {
		if name, ok := g.names[t]; ok {
			if len(t.Derive) > 0 {
				out = append(out, sqlb.Fmt("SELECT %s FROM memory.main.%s h LEFT JOIN (%s) s ON s.series_id = h.series_id",
					read.hotDerivedSelect(), sqlb.Ident(name), sn.seriesLookup(ctx)))
			} else {
				out = append(out, sqlb.Fmt("SELECT %s FROM %s", read.hotProjection(), read.hotSource(name)))
			}
		}
	}
	return out
}

// seriesLookup maps series_id to metric_name over everything visible to this
// snapshot, plus the current lake (covers a series row flushed by a newer
// snapshot than the pinned one while a sample of it is still hot).
func (sn *Snapshot) seriesLookup(ctx context.Context) sqlb.SQL {
	if sn.seriesRel.IsZero() {
		sn.seriesRel = sqlb.Fmt(
			"SELECT series_id, any_value(metric_name) AS metric_name FROM ((SELECT series_id, metric_name FROM %s) UNION ALL (SELECT series_id, metric_name FROM lake.metrics_series)) GROUP BY series_id",
			sn.From(ctx, MetricsSeries))
	}
	return sn.seriesRel
}
