package logql

// Stream resolution for the metadata queries: which streams have lines in a
// time range, and their labels.

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/sqlb"
	"github.com/novirmor/obsd/internal/store"
)

const (
	// streamCacheMax bounds the cached label sets (~400 bytes each).
	streamCacheMax = 50_000
	// streamFetchIn is the most stream ids looked up by an IN list; a
	// larger miss reads the labels of every stream in the range.
	streamFetchIn = 500
)

type streamKey struct {
	tenant string
	id     uint64
}

// streamCache maps stream ids to their labels. A stream id is the hash of
// its labels, so an entry never goes stale; the cache only saves reading the
// labels column, a map per row and by far the widest part of a label query.
type streamCache struct {
	mu sync.RWMutex
	m  map[streamKey]model.Labels
}

// split returns the labels of the cached ids and the ids it does not have.
func (c *streamCache) split(tenant string, ids []uint64) (map[uint64]model.Labels, []uint64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	found := make(map[uint64]model.Labels, len(ids))
	var missing []uint64
	for _, id := range ids {
		if ls, ok := c.m[streamKey{tenant, id}]; ok {
			found[id] = ls
		} else {
			missing = append(missing, id)
		}
	}
	return found, missing
}

// add caches fetched label sets. A full cache starts over: the streams still
// in use come back with the next query.
func (c *streamCache) add(tenant string, fetched map[uint64]model.Labels) {
	if len(fetched) > streamCacheMax {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil || len(c.m)+len(fetched) > streamCacheMax {
		c.m = make(map[streamKey]model.Labels, len(fetched))
	}
	for id, ls := range fetched {
		c.m[streamKey{tenant, id}] = ls
	}
}

// streams returns the label set of every stream of the tenant with a line in
// [start, end].
func (e *Engine) streams(ctx context.Context, sn *store.Snapshot, tenant string, start, end time.Time) ([]model.Labels, error) {
	where := sqlb.Fmt("tenant_id = %s AND ts >= %s AND ts <= %s", q(tenant), tsNs(start.UnixNano()), tsNs(end.UnixNano()))
	ids, err := e.streamIDs(ctx, sqlb.Fmt("SELECT DISTINCT stream_id FROM %s WHERE %s",
		sn.From(ctx, store.Logs, "tenant_id", "ts", "stream_id"), where))
	if err != nil {
		return nil, err
	}
	slices.Sort(ids) // a stable IN list
	found, missing := e.streamLabels.split(tenant, ids)
	if len(missing) > 0 {
		if len(missing) <= streamFetchIn {
			in := make([]sqlb.SQL, len(missing))
			for i, id := range missing {
				in[i] = sqlb.Int(id)
			}
			where = sqlb.Fmt("%s AND stream_id IN (%s)", where, sqlb.Join(in, ", "))
		}
		fetched, err := e.fetchStreamLabels(ctx, sqlb.Fmt(
			"SELECT stream_id, map_keys(l), map_values(l) FROM (SELECT stream_id, any_value(labels) AS l FROM %s WHERE %s GROUP BY stream_id)",
			sn.From(ctx, store.Logs, "tenant_id", "ts", "stream_id", "labels"), where))
		if err != nil {
			return nil, err
		}
		e.streamLabels.add(tenant, fetched)
		for id, ls := range fetched {
			found[id] = ls
		}
	}
	out := make([]model.Labels, 0, len(ids))
	for _, id := range ids {
		out = append(out, found[id])
	}
	return out, nil
}

func (e *Engine) streamIDs(ctx context.Context, query sqlb.SQL) ([]uint64, error) {
	rows, err := e.st.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []uint64
	for rows.Next() {
		var id uint64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (e *Engine) fetchStreamLabels(ctx context.Context, query sqlb.SQL) (map[uint64]model.Labels, error) {
	rows, err := e.st.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[uint64]model.Labels{}
	for rows.Next() {
		var id uint64
		var ks, vs []any
		if err := rows.Scan(&id, &ks, &vs); err != nil {
			return nil, err
		}
		m := map[string]string{}
		toLabels(ks, vs, m)
		out[id] = model.FromMap(m)
	}
	return out, rows.Err()
}

// matchAll reports whether a stream passes every matcher; a missing label
// counts as empty, as in matcherSQL.
func matchAll(ms []*labels.Matcher, ls model.Labels) bool {
	for _, m := range ms {
		if !m.Matches(ls.Get(m.Name)) {
			return false
		}
	}
	return true
}
