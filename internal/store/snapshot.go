package store

// Read path: a Snapshot pins one lake version plus the hot generations
// that version does not contain.

import (
	"context"
	"fmt"
	"math"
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
	s.makeVisible(signals...)
	if err := s.publishLate(ctx); err != nil { // before local readers see the rows
		return nil, err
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
func (sn *Snapshot) SampleValuesByID(lakePredicate sqlb.SQL) sqlb.SQL {
	return sn.sampleValuesByID(context.Background(), lakePredicate, math.MinInt64, RemoteFilter{})
}

// sampleValueCols are the columns SampleValuesByID reads.
var sampleValueCols = sqlb.Fmt("tenant_id, series_id, ts, value")

func (sn *Snapshot) sampleValuesByID(ctx context.Context, lakePredicate sqlb.SQL, fromNs int64, f RemoteFilter) sqlb.SQL {
	parts := []sqlb.SQL{sqlb.Fmt("(SELECT %s FROM lake.metrics_samples AT (VERSION => %s) WHERE %s", sampleValueCols, sqlb.Int(sn.Version), lakePredicate)}
	for _, g := range sn.gens {
		if name, ok := g.names[MetricsSamples]; ok {
			parts = append(parts, sqlb.Fmt(" UNION ALL SELECT %s FROM memory.main.%s", sampleValueCols, sqlb.Ident(name)))
		}
	}
	f.Raw = true // only the value columns are read
	for _, p := range sn.remoteParts(ctx, MetricsSamples, fromNs, sampleValueCols, f) {
		parts = append(parts, sqlb.Fmt(" UNION ALL %s", p))
	}
	parts = append(parts, sqlb.Fmt(")"))
	return sqlb.Concat(parts...)
}

// From returns a parenthesized relation over lake + hot data for t.
func (sn *Snapshot) From(t *Table) sqlb.SQL {
	return sn.lakeAndHot(t, sn.hotParts(context.Background(), t, math.MinInt64, RemoteFilter{}))
}

// FromWithFilter is From with the remote hot parts narrowed by f and a lower
// time bound. The lake scan is always included; callers add their own time
// predicates. It lets a querier fetch only the ingesters' rows it needs
// without reading the lake per request.
func (sn *Snapshot) FromWithFilter(ctx context.Context, t *Table, fromNs int64, f RemoteFilter) sqlb.SQL {
	return sn.lakeAndHot(t, sn.hotParts(ctx, t, fromNs, f))
}

// lakeAndHot is (lake scan of t at the pinned version UNION ALL each hot part).
func (sn *Snapshot) lakeAndHot(t *Table, hot []sqlb.SQL) sqlb.SQL {
	parts := make([]sqlb.SQL, 0, len(hot)+2)
	parts = append(parts, sqlb.Fmt("(SELECT %s FROM lake.%s AT (VERSION => %s)", t.lakeProjection(), t.ident(), sqlb.Int(sn.Version)))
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
func (sn *Snapshot) hotParts(ctx context.Context, t *Table, fromNs int64, f RemoteFilter) []sqlb.SQL {
	out := sn.remoteParts(ctx, t, fromNs, sqlb.Fmt("*"), f)
	for _, g := range sn.gens {
		if name, ok := g.names[t]; ok {
			if len(t.Derive) > 0 {
				out = append(out, sqlb.Fmt("SELECT %s FROM memory.main.%s h LEFT JOIN (%s) s ON s.series_id = h.series_id",
					t.hotDerivedSelect(), sqlb.Ident(name), sn.seriesLookup()))
			} else {
				out = append(out, sqlb.Fmt("SELECT %s FROM %s", t.hotProjection(), t.hotSource(name)))
			}
		}
	}
	return out
}

// seriesLookup maps series_id to metric_name over everything visible to this
// snapshot, plus the current lake (covers a series row flushed by a newer
// snapshot than the pinned one while a sample of it is still hot).
func (sn *Snapshot) seriesLookup() sqlb.SQL {
	if sn.seriesRel.IsZero() {
		sn.seriesRel = sqlb.Fmt(
			"SELECT series_id, any_value(metric_name) AS metric_name FROM ((SELECT series_id, metric_name FROM %s) UNION ALL (SELECT series_id, metric_name FROM lake.metrics_series)) GROUP BY series_id",
			sn.From(MetricsSeries))
	}
	return sn.seriesRel
}
