// Package store owns the embedded DuckDB instance, the attached DuckLake
// catalog (Parquet on S3), and the in-memory hot buffer that holds data
// until it is flushed to the lake.
//
// Consistency between hot data and the lake: every flush commits a whole
// hot "generation" into the lake in one transaction and records the lake
// snapshot that contains it. Queries pin a lake snapshot (AT (VERSION => n))
// and union only the generations not yet visible in that snapshot, so a row
// is never seen twice or missed while a flush is in flight.
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/query/sqlfn"
	"github.com/novirmor/obsd/internal/sqlb"
)

type Store struct {
	cfg *config.Config
	log *slog.Logger
	DB  *sql.DB
	cn  *duckdb.Connector

	mu      sync.Mutex // guards live, pending, genSeq, committing, preCommit
	live    []*gen
	pending []*gen // rotated generations not yet committed to the lake
	genSeq  int
	// committing is set while a flush commit may already be visible in the
	// catalog but its generations are not yet marked flushed. Readers then
	// pin preCommit, a snapshot older than that commit, so they see the
	// committing generations from the hot tables only. This keeps the catalog
	// round trips (commit, snapshot reads) outside mu.
	committing bool
	preCommit  int64
	unresolved *unresolvedCommit // see resolveCommit; guarded by mu

	series *seriesIndex // in-memory metrics_series, see seriesindex.go

	gcReq  chan struct{} // asks gcLoop to drop released generations; never closed
	gcStop chan struct{}
	gcDone chan struct{}

	// appendLag is how long appended rows may stay buffered (invisible)
	// when no query asks for them; 0 flushes every write group.
	appendLag time.Duration
	// appendFlushRows bounds the rows buffered in appenders between
	// flushes, per signal (OBSD_APPEND_FLUSH_ROWS).
	appendFlushRows int64
	walOpts         walOptions
	walNode         string

	// walReplay records, per signal, what WAL recovery replayed at open:
	// [0] rows replayed, [1] bytes skipped at a torn tail, [2] 1 when
	// either happened (an unclean shutdown) else 0. Exposed through
	// WALReplay so the durability contract is alertable.
	walReplay map[string][3]int64

	bounds  lakeBounds   // lake time-column maxima for hot-only reads
	hotOnly atomic.Int64 // relations built without the lake
	late    lateMarks    // late-write marks for the results cache

	// Remote hot reads (split mode), see remotehot.go. An ingester keeps
	// flushed generations for hotGrace so a querier pinned to a slightly
	// older lake version still finds them; droppedUpTo (under mu) is the
	// newest flushedAt dropped, below which it can no longer answer.
	hotGrace        time.Duration
	hotReadTimeout  time.Duration
	hotReadWait     time.Duration
	hotReadStrict   bool
	droppedUpTo     int64
	remotes         []string // querier: ingester base URLs
	remoteHTTP      *http.Client
	remoteSeq       atomic.Int64
	hotReadRetries  atomic.Int64
	hotReadPartial  atomic.Int64
	walBackend      string
	walWaitReplicas int
	walTakeoverOK   atomic.Int64
	walTakeoverErr  atomic.Int64
	walTakeoverRows map[string]*atomic.Int64
	walClientMu     sync.Mutex
	walClient       redis.UniversalClient
	takeoverStop    chan struct{}
	takeoverDone    chan struct{}

	flushMu        sync.Mutex // one flush at a time
	backupMu       sync.Mutex // one backup at a time
	lakeFilesMu    sync.Mutex // Compact and Backup: a backup's files must not be removed under it
	flushConflicts atomic.Int64
	maintMu        sync.Mutex
	maintLease     maintenanceLease
	leaseNodeID    string
	advertiseURL   string
	leaseHeartbeat time.Duration
	leaseTTL       time.Duration
	cluster        *redisCluster
	histSync       *redisHistSync
	signals        map[string]*signalBuf
	closed         atomic.Bool
	disk           *diskGuard
	admission      sync.RWMutex // Close waits for all accepted requests to be acknowledged

	// hotMax is the generation size that triggers a flush, per signal:
	// ingest.hot_max_bytes unless OBSD_METRICS_HOT_MAX_BYTES or
	// OBSD_TRACES_HOT_MAX_BYTES overrides it. A larger generation amortises
	// the fixed cost of a flush (commit, file, sort setup).
	hotMax map[string]int64

	// arrowSeq names the registered Arrow views, one per vectorized
	// insert (arrowbuf.go).
	arrowSeq atomic.Int64

	// backlog is the estimated bytes of rotated generations waiting for a
	// lake commit. While flushes fail it grows with every retry; Append
	// refuses new writes with ErrBacklog once it reaches backlogMax
	// (OBSD_HOT_BACKLOG_MAX_BYTES, 0 = no limit).
	backlog    atomic.Int64
	backlogMax int64

	flushReqOnce sync.Once
	flushReqs    chan struct{} // see FlushRequests
}

type signalBuf struct {
	name     string
	tables   []*Table
	mu       sync.Mutex // serializes appends and rotation
	conn     *sql.Conn
	cur      *gen
	bytes    atomic.Int64
	flushReq chan struct{}
	writes   chan writeRequest

	// groups and grouped count write groups and the requests they
	// carried: their ratio is the average coalescing factor.
	groups, grouped atomic.Int64
	// appenderFlushes counts flushAppenders calls that made rows visible.
	appenderFlushes atomic.Int64

	// Rows appended but not yet flushed (guarded by mu, dirty also read
	// without it). Requests are validated before they are appended
	// (validateBatch), so a later append error cannot leave part of a
	// request behind; the requests themselves are not kept.
	dirty         atomic.Bool
	unflushedRows int64
	scratch       []driver.Value
	failed        error // sticky: an appender flush failed
	// lostRows is set with failed when acknowledged rows may be missing from
	// the hot tables, so reads fail too. Read without mu.
	lostRows atomic.Pointer[error]

	wal   walSink // nil without a WAL
	walCh chan walJob
	// recPool recycles record buffers between appendGroup and the syncer.
	recPool chan []byte
	walEnd  chan struct{} // closed when the syncer exits
	arrow   *duckdb.Arrow // vectorized inserts for hot tables, see arrowbuf.go
}

type gen struct {
	id        int
	signal    string
	names     map[*Table]string
	apps      map[*Table]*duckdb.Appender
	rows      int64
	bytes     int64 // estimated request bytes admitted to this generation
	flushedAt int64 // lake snapshot containing this generation; 0 = not yet
	flushedT  time.Time
	refs      int

	// series holds this generation's acknowledged metrics_series rows for
	// the series index (only when the index is on).
	seriesMu sync.RWMutex
	series   []seriesRow

	// Dictionaries of Dict columns, indexed like Table.dictColumns. seen
	// holds the ids already appended in this generation (guarded by the
	// signal's mu, like the appenders).
	dicts map[*Table][]*genDict

	// walSegs are the WAL segments whose records this generation holds;
	// their files go once a lake commit names them.
	walSegs []string

	// arrow buffers the generation's rows for tables that append
	// columnar (see arrowbuf.go); nil entries use the appender.
	arrow map[*Table]*arrowBuf

	// dictArrow buffers the new dictionary entries of those tables (see
	// dictarrow.go). It outlives dicts, which rotate closes, until
	// materializeArrow has inserted it.
	dictArrow []*dictArrowBuf
}

type genDict struct {
	name string
	app  *duckdb.Appender
	seen map[uint64]struct{}
	// arrow, when set, takes the new entries instead of app (tables whose
	// rows are Arrow-buffered).
	arrow *dictArrowBuf
}

// hotMaxEnv names the per-signal overrides of ingest.hot_max_bytes. Logs
// have none: their oversized-flush split is sized from hot_max_bytes.
var hotMaxEnv = map[string]string{
	SignalMetrics: "OBSD_METRICS_HOT_MAX_BYTES",
	SignalTraces:  "OBSD_TRACES_HOT_MAX_BYTES",
}

// hotMaxFromEnv returns the generation limit per signal: the configured
// ingest.hot_max_bytes, or the signal's override when set.
func hotMaxFromEnv(cfg *config.Config) (map[string]int64, error) {
	out := map[string]int64{}
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		out[sig] = int64(cfg.Ingest.HotMaxBytes)
		name, ok := hotMaxEnv[sig]
		if !ok {
			continue
		}
		n, err := envvar.Bytes(name, out[sig])
		if err != nil {
			return nil, err
		}
		out[sig] = n
	}
	return out, nil
}

// backlogMaxFromEnv returns the limit on rotated, uncommitted generations:
// OBSD_HOT_BACKLOG_MAX_BYTES, by default eight times ingest.hot_max_bytes.
// "0" turns the limit off.
func backlogMaxFromEnv(cfg *config.Config) (int64, error) {
	return envvar.Bytes("OBSD_HOT_BACKLOG_MAX_BYTES", 8*int64(cfg.Ingest.HotMaxBytes))
}

// Open starts DuckDB, attaches the lake and prepares hot buffers.
func Open(ctx context.Context, cfg *config.Config, log *slog.Logger, opts ...Option) (*Store, error) {
	s, err := newStoreSkeleton(cfg, log)
	if err != nil {
		return nil, err
	}
	for _, opt := range opts {
		opt(s)
	}
	if err := s.setup(ctx); err != nil {
		_ = s.DB.Close()
		return nil, err
	}
	if err := s.initQuerySeriesIndex(ctx); err != nil {
		_ = s.DB.Close()
		return nil, err
	}
	if err := sqlfn.Register(ctx, s.DB); err != nil {
		_ = s.DB.Close()
		return nil, fmt.Errorf("register sql functions: %w", err)
	}
	if err := s.initWALOptions(); err != nil {
		_ = s.DB.Close()
		return nil, err
	}
	if err := s.openSignalBuffers(ctx); err != nil {
		return nil, err
	}
	if s.disk, err = newDiskGuard(s.cfg, s.walOpts.dir); err != nil { // the directories exist now
		return nil, err
	}
	if s.walOpts.dir != "" {
		if err := s.recoverWAL(ctx); err != nil {
			return nil, err
		}
	}
	s.startSignalLoops()
	s.gcReq, s.gcStop, s.gcDone = make(chan struct{}, 1), make(chan struct{}), make(chan struct{})
	s.startDiskGuard(s.gcStop)
	go s.gcLoop() //nolint:gosec // G118: runs until Close, not until Open returns
	return s, nil
}

func newStoreSkeleton(cfg *config.Config, log *slog.Logger) (*Store, error) {
	appendLag, err := envvar.Duration("OBSD_APPEND_LAG", 50*time.Millisecond, 0, true)
	if err != nil {
		return nil, err
	}
	hotGrace, err := envvar.Duration("OBSD_HOT_GRACE", 5*time.Second, 0, true)
	if err != nil {
		return nil, err
	}
	hotReadTimeout, err := envvar.Duration("OBSD_HOT_READ_TIMEOUT", 2*time.Second, time.Millisecond, true)
	if err != nil {
		return nil, err
	}
	hotReadWait, err := envvar.Duration("OBSD_HOT_READ_WAIT", 3*time.Second, 0, true)
	if err != nil {
		return nil, err
	}
	hotStrictMode, err := envvar.Enum("OBSD_HOT_READ_STRICT", "off", "on", "off")
	if err != nil {
		return nil, err
	}
	walWaitReplicas, err := envvar.Int("OBSD_WAL_REDIS_WAIT_REPLICAS", 0, 0)
	if err != nil {
		return nil, err
	}
	flushRows, err := envvar.Int("OBSD_APPEND_FLUSH_ROWS", 64<<10, 1)
	if err != nil {
		return nil, err
	}
	hotMax, err := hotMaxFromEnv(cfg)
	if err != nil {
		return nil, err
	}
	backlogMax, err := backlogMaxFromEnv(cfg)
	if err != nil {
		return nil, err
	}
	advertiseURL, leaseHeartbeat, leaseTTL, nodeID, err := clusterEnvOptions()
	if err != nil {
		return nil, err
	}
	cn, err := duckdb.NewConnector("", nil)
	if err != nil {
		return nil, fmt.Errorf("duckdb: %w", err)
	}
	s := &Store{
		cfg: cfg, log: log, DB: sql.OpenDB(cn), cn: cn,
		signals: map[string]*signalBuf{}, series: newSeriesIndex(),
		appendLag: appendLag, hotMax: hotMax, walReplay: map[string][3]int64{},
		backlogMax: backlogMax, appendFlushRows: flushRows,
		hotReadTimeout: hotReadTimeout, hotReadWait: hotReadWait,
		hotReadStrict: hotStrictMode == "on", walWaitReplicas: int(walWaitReplicas),
		walTakeoverRows: map[string]*atomic.Int64{
			SignalMetrics: {}, SignalLogs: {}, SignalTraces: {},
		},
		remoteHTTP:  &http.Client{Transport: newRemoteTransport()},
		leaseNodeID: nodeID, advertiseURL: advertiseURL,
		leaseHeartbeat: leaseHeartbeat, leaseTTL: leaseTTL,
	}
	if cfg.Storage.Catalog.Type == "postgres" && cfg.HasRole("compact") {
		s.maintLease = newPGMaintenanceLease(s.DB, s.leaseNodeID)
	}
	// Split mode: a querier reads the ingesters' hot data, an ingester keeps
	// flushed generations briefly for such readers. These options stay in the
	// environment to preserve the shared config contract.
	if cfg.HasRole("query") && !cfg.HasRole("ingest") {
		for _, u := range strings.Split(os.Getenv("OBSD_INGESTER_URLS"), ",") {
			if u = strings.TrimRight(strings.TrimSpace(u), "/"); u != "" {
				s.remotes = append(s.remotes, u)
			}
		}
	}
	if cfg.HasRole("ingest") && !cfg.HasRole("query") {
		s.hotGrace = hotGrace
	}
	return s, nil
}

func (s *Store) initQuerySeriesIndex(ctx context.Context) error {
	// Only processes that answer queries keep the series index.
	if !s.cfg.HasRole("query") {
		s.series.disabled = true
		return nil
	}
	var v int64
	if err := s.DB.QueryRowContext(ctx, currentSnapshotSQL).Scan(&v); err != nil {
		return fmt.Errorf("current snapshot: %w", err)
	}
	return s.series.catchUp(ctx, s.DB, v)
}

func (s *Store) initWALOptions() error {
	var err error
	if s.walOpts, err = walOptionsFromEnv(s.cfg); err != nil {
		return err
	}
	s.walBackend = s.walOpts.backend
	if s.walOpts.dir == "" {
		if s.cfg.HasRole("ingest") {
			s.log.Warn("no write-ahead log: acknowledged writes are lost on a crash before the next flush (set OBSD_WAL_DIR)")
		}
		return nil
	}
	s.log.Info("write-ahead log", "dir", s.walOpts.dir, "sync", [...]string{"batch", "always", "off"}[s.walOpts.sync])
	if s.walNode, err = walNode(s.walOpts.dir); err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	return nil
}

func (s *Store) openSignalBuffers(ctx context.Context) error {
	for _, sig := range []string{SignalMetrics, SignalLogs, SignalTraces} {
		conn, err := s.DB.Conn(ctx)
		if err != nil {
			return err
		}
		sb := &signalBuf{name: sig, tables: SignalTables(sig), conn: conn, flushReq: make(chan struct{}, 1)}
		s.signals[sig] = sb
		if err := conn.Raw(func(dc any) error {
			var err error
			sb.arrow, err = duckdb.NewArrowFromConn(dc.(driver.Conn))
			return err
		}); err != nil {
			return fmt.Errorf("arrow %s: %w", sig, err)
		}
		if err := s.newGen(ctx, sb); err != nil {
			return err
		}
		if s.walOpts.dir != "" {
			if sb.wal, err = newWALWriter(s.walOpts.dir, sig, s.walOpts.sync); err != nil {
				return fmt.Errorf("wal: %w", err)
			}
		}
	}
	return nil
}

func (s *Store) startSignalLoops() {
	for _, sb := range s.signals {
		sb.writes = make(chan writeRequest, 8)
		if sb.wal != nil {
			sb.walCh, sb.walEnd, sb.recPool = make(chan walJob, 16), make(chan struct{}), make(chan []byte, 32)
			go sb.syncLoop()
			sb.wal.startSync()
		}
		go sb.writeLoop(s)
	}
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// metadataDB is the DuckLake catalog database DuckDB attaches for "lake".
// Its tables follow the DuckLake spec. Reading them directly is cheaper than
// the lake's table functions: current_snapshot() costs ~1.9 ms per call,
// max(snapshot_id) here ~0.36 ms, and snapshots() scans every snapshot
// (15 ms at 3,000) where the snapshot_id filter here stays at ~0.4 ms.
const metadataDB = "__ducklake_metadata_lake"

var currentSnapshotSQL = sqlb.Fmt("SELECT max(snapshot_id) FROM %s.ducklake_snapshot", sqlb.Ident(metadataDB)).String()

// Close flushes remaining data and closes DuckDB.
func (s *Store) Close(ctx context.Context) error {
	s.admission.Lock()
	defer s.admission.Unlock()
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	for _, sb := range s.signals {
		close(sb.writes)
	}
	err := s.Flush(ctx)
	// Close runs after all accepted requests; stop background drops before
	// the database goes away (Flush above already ran a final gc pass).
	close(s.gcStop)
	<-s.gcDone
	for _, sb := range s.signals {
		sb.mu.Lock()
		for _, buf := range sb.cur.arrow {
			buf.release()
		}
		sb.cur.releaseDictArrow()
		for _, app := range sb.cur.apps {
			_ = app.Close() // the WAL keeps rows the final flush did not take
		}
		for _, ds := range sb.cur.dicts {
			for _, d := range ds {
				_ = d.app.Close()
			}
		}
		if sb.wal != nil {
			close(sb.walCh)
			<-sb.walEnd
			if werr := sb.wal.close(); werr != nil && err == nil {
				err = werr
			}
			if sb.cur.rows == 0 { // the final flush took everything else
				for _, seg := range sb.cur.walSegs {
					_ = sb.wal.removeSegment(seg)
				}
			}
		}
		sb.conn.Close()
		sb.mu.Unlock()
	}
	s.stopTakeover()
	s.releaseMaintLease(ctx)
	s.stopCluster(ctx, err == nil)
	s.stopHistSync()
	if s.remoteHTTP != nil {
		s.remoteHTTP.CloseIdleConnections()
	}
	if cerr := s.DB.Close(); err == nil {
		err = cerr
	}
	return err
}

func clusterEnvOptions() (advertiseURL string, heartbeat, ttl time.Duration, nodeID string, err error) {
	if raw := os.Getenv("OBSD_ADVERTISE_URL"); strings.TrimSpace(raw) != "" {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		u, perr := url.Parse(trimmed)
		if perr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return "", 0, 0, "", envvar.Error("OBSD_ADVERTISE_URL", raw, "an http(s)://host:port URL")
		}
		advertiseURL = trimmed
	}
	heartbeat, err = envvar.Duration("OBSD_LEASE_HEARTBEAT", 500*time.Millisecond, 100*time.Millisecond, true)
	if err != nil {
		return "", 0, 0, "", err
	}
	ttl, err = envvar.Duration("OBSD_LEASE_TTL", 2*time.Second, 300*time.Millisecond, true)
	if err != nil {
		return "", 0, 0, "", err
	}
	if ttl < 3*heartbeat {
		return "", 0, 0, "", envvar.Error("OBSD_LEASE_TTL", os.Getenv("OBSD_LEASE_TTL"), "a duration >= 3 * OBSD_LEASE_HEARTBEAT")
	}
	if rawID := strings.TrimSpace(os.Getenv("OBSD_NODE_ID")); rawID != "" {
		nodeID = sanitizeLeaseOwner(rawID)
	} else {
		nodeID = strings.ToLower(rand.Text()[:16])
	}
	return advertiseURL, heartbeat, ttl, nodeID, nil
}

// FlushConflicts returns the number of flush commit conflicts retried in place.
func (s *Store) FlushConflicts() int64 { return s.flushConflicts.Load() }

// orderedTables returns a generation's tables in flush order, so derived
// columns (metrics_samples.metric_name) can join tables flushed earlier in
// the same transaction (metrics_series).
func orderedTables(g *gen) []*Table {
	ts := make([]*Table, 0, len(g.names))
	for t := range g.names {
		ts = append(ts, t)
	}
	sort.Slice(ts, func(i, j int) bool {
		if ts[i].flushOrder != ts[j].flushOrder {
			return ts[i].flushOrder < ts[j].flushOrder
		}
		return ts[i].Name < ts[j].Name
	})
	return ts
}
