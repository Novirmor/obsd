//go:build duckdb_arrow

package store

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/duckdb/duckdb-go/v2"
	"github.com/novirmor/obsd/internal/sqlb"
	"golang.org/x/sync/errgroup"
)

// Remote hot reads, split mode. A querier has no hot data of its own: the
// ingesters hold it until their lake flush. Without this, split freshness
// is the flush interval (seconds).
//
// The querier pins lake version V as usual. For a table a query reads, it
// asks every ingester for the rows of its generations not contained in V
// (flushedAt == 0 or > V), as Arrow IPC in the lake column order, and
// materializes them as extra hot parts of the snapshot. The ingester:
//   - waits out a flush commit in flight, so no row is in both the lake at
//     V and the answer;
//   - keeps flushed generations for hotGrace (OBSD_HOT_GRACE, 5s), and
//     refuses with 409 when V is older than a generation it dropped.
// Both sides filter on the time column when the reader gave a lower bound.

// ErrHotGone means the ingester no longer holds a generation the pinned
// version still needs; the query must be retried on a newer snapshot.
var ErrHotGone = errors.New("ingester dropped hot data newer than the pinned lake version; retry the query")

const hotContentType = "application/vnd.apache.arrow.stream"

var tablesByName = func() map[string]*Table {
	m := map[string]*Table{}
	for _, t := range AllTables {
		m[t.Name] = t
	}
	return m
}()

// ServeHot writes, as Arrow IPC, the rows of table's hot generations not
// contained in lake version v, with time >= fromNs when the table has a
// time column.
func (s *Store) ServeHot(ctx context.Context, w io.Writer, table string, v, fromNs int64, f RemoteFilter) (rows int64, err error) {
	t := tablesByName[table]
	if t == nil {
		return 0, fmt.Errorf("unknown table %q", table)
	}
	s.makeVisible(t.Signal)
	// Every row appended so far is visible now; its late-write marks and
	// hot histogram metric names must reach Valkey before the rows do.
	if err := s.publishLate(ctx); err != nil {
		return 0, err
	}
	if s.histSync != nil {
		if err := s.histSync.publish(ctx); err != nil && s.log != nil {
			s.log.Warn("publish hot histogram metric names", "err", err)
		}
	}
	sn, err := s.pinHotSnapshot(t, v)
	if err != nil {
		return 0, err
	}
	defer sn.Release()
	q, err := buildServeHotQuery(ctx, sn, t, fromNs, f)
	if err != nil {
		return 0, err
	}
	return streamArrowIPC(ctx, s.DB, w, q.String())
}

func (s *Store) pinHotSnapshot(t *Table, v int64) (*Snapshot, error) {
	for deadline := time.Now().Add(5 * time.Second); ; {
		s.mu.Lock()
		if !s.committing {
			if v < s.droppedUpTo {
				s.mu.Unlock()
				return nil, ErrHotGone
			}
			sn := &Snapshot{s: s, Version: v}
			for _, g := range s.live {
				if g.signal == t.Signal && (g.flushedAt == 0 || g.flushedAt > v) {
					g.refs++
					sn.gens = append(sn.gens, g)
				}
			}
			s.mu.Unlock()
			return sn, nil
		}
		s.mu.Unlock()
		if time.Now().After(deadline) {
			return nil, errors.New("flush commit still in flight")
		}
		time.Sleep(time.Millisecond)
	}
}

func buildServeHotQuery(ctx context.Context, sn *Snapshot, t *Table, fromNs int64, f RemoteFilter) (sqlb.SQL, error) {
	raw := f.Raw && t == MetricsSamples
	if raw {
		f.Metric = "" // no metric_name column in the raw rows
	}
	conds, err := f.sql(t)
	if err != nil {
		return sqlb.SQL{}, err
	}
	parts := sn.hotParts(ctx, t, fromNs, RemoteFilter{})
	if raw {
		parts = sn.rawHotSampleParts()
	}
	if t == Logs && len(f.Labels) > 0 {
		parts, conds, err = buildLogsDictHotParts(sn, t, f)
		if err != nil {
			return sqlb.SQL{}, err
		}
	}
	if len(parts) == 0 {
		if raw {
			return sqlb.Fmt("SELECT %s FROM lake.metrics_samples LIMIT 0", sampleValueCols), nil
		}
		return sqlb.Fmt("SELECT %s FROM lake.%s LIMIT 0", t.lakeProjection(), t.ident()), nil
	}
	q := sqlb.Fmt("SELECT * FROM (%s)", sqlb.Join(parts, " UNION ALL "))
	if col := timeColumns[t]; col != "" && fromNs != math.MinInt64 {
		conds = append(conds, sqlb.Fmt("%s >= make_timestamp_ns(%s)", sqlb.Ident(col), sqlb.Int(fromNs)))
	}
	if len(conds) > 0 {
		q = sqlb.Fmt("%s WHERE %s", q, sqlb.Join(conds, " AND "))
	}
	return q, nil
}

func buildLogsDictHotParts(sn *Snapshot, t *Table, f RemoteFilter) ([]sqlb.SQL, []sqlb.SQL, error) {
	// Match the streams on the labels dictionary, where each label set
	// appears once, and pick the rows by id; decoding the map of every
	// hot row to test it was the cost of a log panel in split mode.
	dict, err := f.labelConds(sqlb.Fmt("map(k, v)"))
	if err != nil {
		return nil, nil, err
	}
	parts := make([]sqlb.SQL, 0, len(sn.gens))
	for _, g := range sn.gens {
		if name, ok := g.names[Logs]; ok {
			parts = append(parts, sqlb.Fmt("SELECT %s FROM %s WHERE h.labels_id IN (SELECT id FROM memory.main.%s WHERE %s)",
				t.hotProjection(), t.hotSource(name), sqlb.Ident(dictName(name, "labels")), sqlb.Join(dict, " AND ")))
		}
	}
	f.Labels = nil // applied above
	conds, err := f.sql(t)
	if err != nil {
		return nil, nil, err
	}
	return parts, conds, nil
}

func streamArrowIPC(ctx context.Context, db *sql.DB, w io.Writer, q string) (rows int64, err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	return rows, conn.Raw(func(dc any) error {
		ar, err := duckdb.NewArrowFromConn(dc.(driver.Conn))
		if err != nil {
			return err
		}
		rdr, err := ar.QueryContext(ctx, q)
		if err != nil {
			return err
		}
		defer rdr.Release()
		wr := ipc.NewWriter(w, ipc.WithSchema(rdr.Schema()))
		for rdr.Next() {
			rec := rdr.RecordBatch()
			rows += rec.NumRows()
			if err := wr.Write(rec); err != nil {
				return err
			}
		}
		if err := rdr.Err(); err != nil {
			return err
		}
		return wr.Close()
	})
}

type remoteKey struct {
	table  *Table
	filter string
}

type remoteRel struct {
	fromNs int64
	tables []string
	err    error
}

func newRemoteHTTPClient() *http.Client {
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{Transport: tr}
}

func (s *Store) remoteURLs(ctx context.Context) []string {
	if !s.cfg.HasRole("query") || s.cfg.HasRole("ingest") {
		return nil
	}
	if s.cluster != nil {
		if urls, _, err := s.cluster.discover(ctx); err == nil && len(urls) > 0 {
			return urls
		}
	}
	return s.remotes
}

// remoteParts returns SELECT cols FROM each ingester's rows of t (time >=
// fromNs), fetching them on first use within this snapshot.
func (sn *Snapshot) remoteParts(ctx context.Context, t *Table, fromNs int64, cols sqlb.SQL, f RemoteFilter) []sqlb.SQL {
	remotes := sn.s.remoteURLs(ctx)
	if len(remotes) == 0 {
		return nil
	}
	sn.remoteMu.Lock()
	defer sn.remoteMu.Unlock()
	if sn.remote == nil {
		sn.remote = map[remoteKey]*remoteRel{}
	}
	key := remoteKey{t, f.key()}
	rel := sn.remote[key]
	if rel == nil || rel.err != nil || rel.fromNs > fromNs {
		if rel != nil {
			sn.s.dropTables(rel.tables)
		}
		rel = sn.fetchAllRemotes(ctx, remotes, t, fromNs, f)
		if rel.err != nil && sn.s.cluster != nil {
			sn.s.cluster.invalidate()
		}
		sn.remote[key] = rel
	}
	if rel.err != nil {
		// Fails at bind time with the cause in the message.
		return []sqlb.SQL{sqlb.Fmt("SELECT %s FROM memory.main.%s", cols, sqlb.QuotedIdent(rel.err.Error()))}
	}
	out := make([]sqlb.SQL, 0, len(rel.tables))
	for _, name := range rel.tables {
		out = append(out, sqlb.Fmt("SELECT %s FROM memory.main.%s", cols, sqlb.Ident(name)))
	}
	return out
}

func (sn *Snapshot) fetchAllRemotes(ctx context.Context, remotes []string, t *Table, fromNs int64, f RemoteFilter) *remoteRel {
	rel := &remoteRel{fromNs: fromNs}
	body, err := json.Marshal(f)
	if err != nil {
		rel.err = err
		return rel
	}
	if len(remotes) == 1 {
		name, err := sn.fetchRemote(ctx, remotes[0], t, fromNs, body)
		if err != nil {
			rel.err = fmt.Errorf("remote hot %s from %s: %w", t.Name, remotes[0], err)
			return rel
		}
		if name != "" {
			rel.tables = []string{name}
		}
		return rel
	}
	names := make([]string, len(remotes))
	g, gctx := errgroup.WithContext(ctx)
	for i, base := range remotes {
		g.Go(func() error {
			name, err := sn.fetchRemote(gctx, base, t, fromNs, body)
			if err != nil {
				return fmt.Errorf("remote hot %s from %s: %w", t.Name, base, err)
			}
			names[i] = name
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		var partial []string
		for _, n := range names {
			if n != "" {
				partial = append(partial, n)
			}
		}
		sn.s.dropTables(partial)
		rel.err = err
		return rel
	}
	for _, n := range names {
		if n != "" {
			rel.tables = append(rel.tables, n)
		}
	}
	return rel
}

func (sn *Snapshot) fetchRemote(ctx context.Context, base string, t *Table, fromNs int64, body []byte) (string, error) {
	if sn.s.hotReadTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, sn.s.hotReadTimeout)
		defer cancel()
	}
	qv := url.Values{"table": {t.Name}, "version": {strconv.FormatInt(sn.Version, 10)}}
	if fromNs != math.MinInt64 {
		qv.Set("from", strconv.FormatInt(fromNs, 10))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/internal/v1/hot?"+qv.Encode(), bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	client := sn.s.remoteHTTP
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		if resp.Header.Get("X-Obsd-Rows") == "0" {
			return "", nil // nothing to add: no table, no part
		}
	case http.StatusConflict:
		return "", ErrHotGone
	default:
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	if ct := resp.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(ct, hotContentType) {
		return "", fmt.Errorf("unsupported remote hot content type %q", ct)
	}
	rdr, err := ipc.NewReader(resp.Body)
	if err != nil {
		return "", err
	}
	defer rdr.Release()
	id := sn.s.remoteSeq.Add(1)
	name := fmt.Sprintf("remote_hot_%s_%d", t.Name, id)
	view := fmt.Sprintf("remote_view_%d", id)
	conn, err := sn.s.DB.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	err = conn.Raw(func(dc any) error {
		ar, err := duckdb.NewArrowFromConn(dc.(driver.Conn))
		if err != nil {
			return err
		}
		release, err := ar.RegisterView(rdr, view)
		if err != nil {
			return err
		}
		defer release()
		_, err = dc.(driver.ExecerContext).ExecContext(ctx, sqlb.Fmt("CREATE TABLE memory.main.%s AS SELECT * FROM %s", sqlb.Ident(name), sqlb.Ident(view)).String(), nil)
		return err
	})
	if err != nil {
		return "", err
	}
	return name, nil
}

func (sn *Snapshot) dropRemote() {
	sn.remoteMu.Lock()
	defer sn.remoteMu.Unlock()
	for _, rel := range sn.remote {
		sn.s.dropTables(rel.tables)
	}
	sn.remote = nil
}

func (s *Store) dropTables(names []string) {
	for _, name := range names {
		if _, err := s.DB.ExecContext(context.Background(), dropHotSQL(name).String()); err != nil {
			s.log.Warn("drop remote hot table", "table", name, "err", err)
		}
	}
}
