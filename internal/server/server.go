// Package server wires storage, ingest and query components by role and
// runs the HTTP/gRPC listeners and background loops.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/api/jaeger"
	"github.com/novirmor/obsd/internal/api/loki"
	"github.com/novirmor/obsd/internal/api/prom"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/query/promql"
	"github.com/novirmor/obsd/internal/query/traces"
	"github.com/novirmor/obsd/internal/ruler"
	"github.com/novirmor/obsd/internal/scraper"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/tenant"
)

// Version is the release this source tree is. Builds override it with
// -ldflags "-X .../internal/server.Version=..." (task build: git describe);
// TestVersionMatchesChangelog keeps it equal to the newest CHANGELOG entry.
var Version = "0.3.0"

type Server struct {
	cfg     *config.Config
	log     *slog.Logger
	Store   *store.Store
	Ingest  *ingest.Service
	PromQL  *promql.Engine
	LogQL   *logql.Engine
	Traces  *traces.Engine
	Scraper *scraper.Runner
	Ruler   *ruler.Runner
	tenants *tenant.Resolver

	flushes, flushErrors, compactions, compactErrors atomic.Int64
	ready                                            atomic.Bool

	// Query admission: one gate for every read API, because the shared
	// DuckDB is one engine and one process (W4.3).
	querySlots     chan struct{}
	queryActive    atomic.Int64
	queryCancelled atomic.Int64

	httpReadTimeout time.Duration // OBSD_HTTP_READ_TIMEOUT
	backupDir       string        // OBSD_BACKUP_DIR; empty: no backup endpoint
}

// httpReadTimeoutFromEnv returns OBSD_HTTP_READ_TIMEOUT: the time a client
// gets to send a whole request, body included. Default 2m; 0 turns it off.
func httpReadTimeoutFromEnv() (time.Duration, error) {
	return envvar.Duration("OBSD_HTTP_READ_TIMEOUT", 2*time.Minute, 0, false)
}

func New(ctx context.Context, cfg *config.Config, log *slog.Logger) (*Server, error) {
	if err := promql.ValidateCacheOptions(); err != nil {
		return nil, err
	}
	if _, err := ingest.NativeExpHistogramsFromEnv(); err != nil {
		return nil, err
	}
	readTimeout, err := httpReadTimeoutFromEnv()
	if err != nil {
		return nil, err
	}
	if _, err := envvar.Enum("OBSD_DUCKSTREAM", "on", "on", "off"); err != nil {
		return nil, err
	}
	peerFwdOn, peerFwdTimeout, err := ingest.PeerForwardFromEnv()
	if err != nil {
		return nil, err
	}
	backupDir, err := backupDirFromEnv(cfg)
	if err != nil {
		return nil, err
	}
	spanOpt, spanOn, err := spanMetricsFromEnv(cfg, log)
	if err != nil {
		return nil, err
	}
	st, err := store.Open(ctx, cfg, log)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, log: log, Store: st, tenants: tenant.NewResolver(cfg.Auth), httpReadTimeout: readTimeout, backupDir: backupDir}
	qn := cfg.Query.MaxConcurrent
	if qn <= 0 {
		qn = 4
	}
	s.querySlots = make(chan struct{}, qn)
	s.Ingest = ingest.NewService(cfg, st, log)
	if spanOn {
		s.Ingest.SpanMetrics = ingest.NewSpanMetrics(s.Ingest.Metrics, spanOpt)
		log.Info("span metrics on", "settings", spanOpt.String())
	}
	if cfg.HasRole("ingest") && peerFwdOn {
		s.Ingest.Router = ingest.NewRouter(st, peerFwdTimeout, log)
	}
	s.PromQL = promql.NewEngine(st, promql.Options{
		Lookback: cfg.PromQL.LookbackDelta, Timeout: cfg.Query.Timeout,
		MaxPoints: cfg.Query.MaxPoints, MaxSamples: cfg.Query.MaxSamples,
		MaxConcurrent: cfg.Query.MaxConcurrent, Log: log,
	})
	if err := s.enableResultsCache(ctx); err != nil {
		st.Close(ctx)
		return nil, err
	}
	s.LogQL = logql.NewEngine(st, logql.Options{
		Timeout: cfg.Query.Timeout, MaxLines: cfg.LogQL.MaxLines,
		MaxMetricLines: cfg.LogQL.MaxMetricLines, MaxQueryLength: cfg.LogQL.MaxLookback,
	})
	s.Traces = traces.NewEngine(st, cfg.Query.Timeout, cfg.Traces.IDLookupWindow)
	scrapeCfg := os.Getenv("OBSD_SCRAPE_CONFIG")
	if cfg.HasRole("scrape") && scrapeCfg == "" {
		st.Close(ctx)
		return nil, errors.New("OBSD_SCRAPE_CONFIG (or -scrape-config) is required for the scrape role")
	}
	if scrapeCfg != "" && (cfg.HasRole("scrape") || cfg.HasRole("ingest")) {
		sc, err := scraper.New(scrapeCfg, false, scraper.NewIngestAppendable(s.Ingest, cfg.Auth.DefaultTenant), log)
		if err != nil {
			st.Close(ctx)
			return nil, err
		}
		s.Scraper = sc
	}
	if err := s.initRuler(cfg, log); err != nil {
		st.Close(ctx)
		return nil, err
	}
	return s, nil
}

// Handler builds the main HTTP handler (query APIs, remote write, Loki push, OTLP/HTTP).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	wrap := s.tenants.Middleware
	pa := &prom.API{Engine: s.PromQL, Ingest: s.Ingest, Log: s.log, Retention: s.cfg.Retain.Metrics, Version: Version}
	s.registerScraperAndRuler(mux, pa)
	la := &loki.API{Engine: s.LogQL, Ingest: s.Ingest, Version: Version}
	if s.cfg.HasRole("ingest") {
		pa.RegisterWrite(mux, wrap)
		la.RegisterWrite(mux, wrap)
		otlp := (&ingest.OTLP{Svc: s.Ingest, Tenants: s.tenants}).HTTPHandler()
		mux.Handle("/otlp/", wrap(http.StripPrefix("/otlp", otlp)))
		mux.Handle("/api/v1/otlp/", wrap(http.StripPrefix("/api/v1/otlp", otlp)))
		// Split mode: queriers read the not yet flushed rows from here. It is
		// an internal endpoint; keep it off networks clients can reach.
		mux.HandleFunc("POST /internal/v1/hot", s.serveHot)
		mux.HandleFunc("POST /internal/v1/ingest/metrics", s.servePeerMetrics)
		mux.HandleFunc("POST /internal/v1/ingest/logs", s.servePeerLogs)
		mux.HandleFunc("POST /internal/v1/ingest/traces", s.servePeerTraces)
	}
	if s.cfg.HasRole("query") {
		qwrap := s.queryGate(wrap)
		pa.RegisterRead(mux, qwrap)
		la.RegisterRead(mux, qwrap)
		ja := &jaeger.API{Engine: s.Traces, DefaultWindow: 24 * time.Hour, SearchLimit: s.cfg.Traces.SearchLimit}
		ja.Register(mux, qwrap, "", "/jaeger")
	}
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if !s.ready.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		if err := s.Store.Failed(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ready\n"))
	})
	mux.HandleFunc("GET /-/ready", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ready\n")) })
	// A failed hot buffer never recovers in place: report unhealthy so a
	// liveness probe restarts the process and WAL replay recovers the writes.
	mux.HandleFunc("GET /-/healthy", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Store.Failed(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("healthy\n"))
	})
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /api/v1/status/lake", func(w http.ResponseWriter, r *http.Request) {
		st, err := s.Store.Stats(r.Context())
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		apiutil.WriteJSON(w, 200, map[string]any{"preset": s.cfg.Preset, "tables": st, "hot_bytes": s.Store.HotBytes(), "hot_rows": s.Store.HotRows()})
	})
	if s.cfg.HasRole("ingest") {
		mux.HandleFunc("POST /api/v1/admin/flush", func(w http.ResponseWriter, r *http.Request) {
			if err := s.Store.Flush(r.Context()); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	if s.cfg.HasRole("compact") {
		mux.HandleFunc("POST /api/v1/admin/compact", func(w http.ResponseWriter, r *http.Request) {
			if err := s.maintain(r.Context(), true); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	if s.backupDir != "" {
		mux.HandleFunc("POST /api/v1/admin/backup", s.serveBackup)
	}
	return s.recoverer(mux)
}

func (s *Server) recoverer(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				s.log.Error("panic in handler", "path", r.URL.Path, "panic", v, "stack", string(debug.Stack()))
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}
		}()
		start := time.Now()
		h.ServeHTTP(w, r)
		s.log.Debug("http", "method", r.Method, "path", r.URL.Path, "took", time.Since(start))
	})
}

// queryGate bounds concurrent read queries and applies the query deadline
// to every query API (Prometheus, Loki, Jaeger), not only PromQL: the
// shared DuckDB is one engine in one process. Requests queue for a slot;
// a client that goes away while waiting is refused, and cancellation —
// client disconnect or deadline — reaches the engine through the request
// context (the DuckDB driver interrupts the running query).
func (s *Server) queryGate(next func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return next(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			if s.cfg.Query.Timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, s.cfg.Query.Timeout)
				defer cancel()
			}
			select {
			case s.querySlots <- struct{}{}:
			case <-ctx.Done():
				s.queryCancelled.Add(1)
				http.Error(w, "query timed out waiting for a query slot: "+ctx.Err().Error(), http.StatusServiceUnavailable)
				return
			}
			defer func() { <-s.querySlots }()
			s.queryActive.Add(1)
			defer s.queryActive.Add(-1)
			h.ServeHTTP(w, r.WithContext(ctx))
			if ctx.Err() != nil {
				s.queryCancelled.Add(1)
			}
		}))
	}
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	st := s.Ingest.Stats
	var p promText
	p.counter("obsd_ingested_samples_total", "Samples accepted.", st.Samples.Load())
	p.counter("obsd_ingested_series_rows_total", "Series rows written.", st.Series.Load())
	p.counter("obsd_ingested_log_lines_total", "Log lines accepted.", st.LogLines.Load())
	p.counter("obsd_ingested_spans_total", "Spans accepted.", st.Spans.Load())
	p.counter("obsd_rejected_samples_total", "Samples rejected (limits, delta temporality, invalid).", st.Rejected.Load())
	p.counter("obsd_ingest_requests_total", "Ingest requests.", st.Requests.Load())
	p.counter("obsd_flushes_total", "Hot buffer flushes.", s.flushes.Load())
	p.counter("obsd_flush_errors_total", "Failed flushes.", s.flushErrors.Load())
	p.counter("obsd_flush_conflicts_total", "Flush commit conflicts retried in place.", s.Store.FlushConflicts())
	p.counter("obsd_compactions_total", "Lake maintenance runs.", s.compactions.Load())
	p.counter("obsd_compaction_errors_total", "Failed maintenance runs.", s.compactErrors.Load())
	p.gauge("obsd_query_active", "Read queries currently holding a query slot.", s.queryActive.Load())
	p.counter("obsd_query_cancelled_total", "Queries cancelled by the deadline or the client disconnect, including requests that timed out waiting for a slot.", s.queryCancelled.Load())
	p.labelled("obsd_hot_bytes", "Approximate bytes buffered in memory.", "gauge", "signal", s.Store.HotBytes())
	wg := s.Store.WriteGroups()
	p.labelled("obsd_ingest_write_groups_total", "Coalesced hot-buffer appends.", "counter", "signal", column(wg, 0))
	p.labelled("obsd_ingest_write_group_requests_total", "Write requests carried by those groups.", "counter", "signal", column(wg, 1))
	p.labelled("obsd_ingest_appender_flushes_total", "Appender flushes that made buffered rows visible.", "counter", "signal", column(wg, 2))
	p.gauge("obsd_late_marks_pending", "Series whose late-write marks wait for Redis; rows behind them are not flushed or served until published.", int64(s.Store.LateMarksPending()))
	backlog, backlogMax := s.Store.Backlog()
	p.gauge("obsd_hot_backlog_bytes", "Estimated bytes of rotated hot generations waiting for a lake commit.", backlog)
	p.gauge("obsd_hot_backlog_max_bytes", "Backlog past which writes are refused (0: no limit).", backlogMax)
	p.gauge("obsd_hot_buffer_failed", "1 when a hot buffer stopped accepting writes until restart.", boolGauge(s.Store.Failed() != nil))
	wr := s.Store.WALReplay()
	p.labelled("obsd_wal_replayed_rows_total", "Rows recovered from the WAL at startup.", "counter", "signal", column(wr, 0))
	p.labelled("obsd_wal_torn_tail_bytes", "Bytes dropped at a torn WAL record at startup: acknowledged writes that did not survive.", "gauge", "signal", column(wr, 1))
	p.labelled("obsd_wal_unclean_shutdown", "1 when startup recovered unflushed rows or dropped a torn tail, 0 after a clean close.", "gauge", "signal", column(wr, 2))
	hits, partial, misses := s.PromQL.CacheStats()
	p.labelled("obsd_promql_results_cache_total", "Range queries by results cache outcome.", "counter", "outcome",
		map[string]int64{"hit": hits, "partial": partial, "miss": misses})
	p.counter("obsd_query_hot_only_reads_total", "Query relations built from hot data alone (window newer than the lake).", s.Store.HotOnlyReads())
	p.labelled("obsd_cluster_ingesters", "Ingester registrations observed in Valkey.", "gauge", "state", s.Store.ClusterIngesterCounts(r.Context()))
	takeoverOK, takeoverErr, takeoverRows := s.Store.TakeoverStats()
	p.labelled("obsd_wal_takeovers_total", "Orphan WAL takeover attempts by outcome.", "counter", "outcome",
		map[string]int64{"ok": takeoverOK, "error": takeoverErr})
	p.labelled("obsd_wal_takeover_rows_total", "Rows recovered by orphan WAL takeovers, by signal.", "counter", "signal", takeoverRows)
	hotRetries, hotPartial := s.Store.HotReadStats()
	p.counter("obsd_hot_read_retries_total", "Remote hot-read retries triggered while waiting for orphan WAL takeover.", hotRetries)
	p.counter("obsd_hot_read_partial_total", "Remote hot reads that fell back to partial results after timeout.", hotPartial)
	if s.Ingest != nil && s.Ingest.Router != nil {
		p.header("obsd_peer_forward_requests_total", "Consistent-hash peer-forward requests by signal and outcome.", "counter")
		for sig, outcomes := range s.Ingest.Router.Stats() {
			for res, v := range outcomes {
				fmt.Fprintf(&p.b, "obsd_peer_forward_requests_total{signal=%q,result=%q} %d\n", sig, res, v)
			}
		}
	}
	writeRuntimeMetrics(&p.b)
	s.writeDuckDBMemory(r.Context(), &p.b)
	s.spanMetricsText(&p)
	p.header("obsd_build_info", "Build information.", "gauge")
	fmt.Fprintf(&p.b, "obsd_build_info{version=%q,preset=%q} 1\n", Version, s.cfg.Preset)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	w.Write([]byte(p.b.String()))
}

// Run serves until ctx is cancelled, then flushes and shuts down.
func (s *Server) Run(ctx context.Context) error {
	g, gctx := errgroup.WithContext(ctx)
	var servers []*http.Server
	serve := func(name, addr string, h http.Handler) {
		// ReadTimeout bounds reading a whole request, body included, so a
		// client cannot hold a connection by trickling a body. No
		// WriteTimeout: query.timeout bounds the work behind a response.
		srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: s.httpReadTimeout, IdleTimeout: 2 * time.Minute}
		servers = append(servers, srv)
		g.Go(func() error {
			s.log.Info("listening", "server", name, "addr", addr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("%s: %w", name, err)
			}
			return nil
		})
	}
	serve("http", s.cfg.Server.HTTPListen, s.Handler())
	var gs *grpc.Server
	if s.cfg.HasRole("ingest") {
		otlp := &ingest.OTLP{Svc: s.Ingest, Tenants: s.tenants}
		if s.cfg.Server.OTLPHTTPListen != "" {
			serve("otlp-http", s.cfg.Server.OTLPHTTPListen, s.recoverer(s.tenantlessOTLP(otlp)))
		}
		if s.cfg.Server.OTLPGRPCListen != "" {
			gs = grpc.NewServer(grpc.MaxRecvMsgSize(int(s.cfg.Ingest.MaxRequestBytes)))
			otlp.RegisterGRPC(gs)
			lis, err := net.Listen("tcp", s.cfg.Server.OTLPGRPCListen)
			if err != nil {
				return fmt.Errorf("otlp-grpc: %w", err)
			}
			g.Go(func() error {
				s.log.Info("listening", "server", "otlp-grpc", "addr", s.cfg.Server.OTLPGRPCListen)
				return gs.Serve(lis)
			})
		}
		g.Go(func() error { return s.flushLoop(gctx) })
		if s.Ingest.SpanMetrics != nil {
			g.Go(func() error {
				s.Ingest.SpanMetrics.Run(gctx)
				return nil
			})
		}
	}
	if s.cfg.HasRole("compact") {
		g.Go(func() error { return s.compactLoop(gctx) })
	}
	if s.Scraper != nil {
		if err := s.Scraper.Start(); err != nil {
			return err
		}
		defer s.Scraper.Stop()
	}
	if s.Ruler != nil {
		if err := s.Ruler.Start(); err != nil {
			return err
		}
		defer s.Ruler.Stop()
	}
	if s.Scraper != nil || s.Ruler != nil {
		g.Go(func() error {
			s.watchReloadSIGHUP(gctx)
			return nil
		})
	}
	s.ready.Store(true)
	g.Go(func() error {
		<-gctx.Done()
		s.ready.Store(false)
		sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		s.Store.BeginDrain(sctx)
		for _, srv := range servers {
			srv.Shutdown(sctx)
		}
		if gs != nil {
			gs.GracefulStop()
		}
		return nil
	})
	err := g.Wait()
	s.Ingest.SpanMetrics.Write(time.Now()) // no request can add spans now
	s.log.Info("shutting down, flushing hot data")
	cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if cerr := s.Store.Close(cctx); cerr != nil {
		s.log.Error("final flush", "err", cerr)
	}
	return err
}

func (s *Server) tenantlessOTLP(o *ingest.OTLP) http.Handler { return o.HTTPHandler() }

// runtimeSamples are the Go runtime counters the performance baseline reads
// (docs/performance-guidance.md §1): cgo crossings per operation, GC CPU share
// and the Go-side heap, which excludes DuckDB and Arrow C memory.
var runtimeSamples = []struct{ metric, name, help, typ string }{
	{"/cpu/classes/gc/total:cpu-seconds", "obsd_go_gc_cpu_seconds_total", "Estimated CPU time spent in the Go GC.", "counter"},
	{"/cpu/classes/total:cpu-seconds", "obsd_go_cpu_seconds_total", "Estimated CPU time available to the Go runtime.", "counter"},
	{"/memory/classes/heap/objects:bytes", "obsd_go_heap_objects_bytes", "Go heap occupied by live and not yet swept objects.", "gauge"},
	{"/gc/cycles/total:gc-cycles", "obsd_go_gc_cycles_total", "Completed GC cycles.", "counter"},
	{"/memory/classes/total:bytes", "obsd_go_memory_mapped_bytes", "All memory mapped by the Go runtime (heap, stacks, runtime metadata); excludes DuckDB.", "gauge"},
	{"/memory/classes/heap/released:bytes", "obsd_go_heap_released_bytes", "Go heap memory returned to the OS.", "gauge"},
}

func writeRuntimeMetrics(b *strings.Builder) {
	samples := make([]metrics.Sample, len(runtimeSamples))
	for i, r := range runtimeSamples {
		samples[i].Name = r.metric
	}
	metrics.Read(samples)
	for i, r := range runtimeSamples {
		var v float64
		switch samples[i].Value.Kind() {
		case metrics.KindUint64:
			v = float64(samples[i].Value.Uint64())
		case metrics.KindFloat64:
			v = samples[i].Value.Float64()
		default:
			continue
		}
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n%s %g\n", r.name, r.help, r.name, r.typ, r.name, v)
	}
	fmt.Fprintf(b, "# HELP obsd_go_cgo_calls_total Go to C calls (DuckDB crossings).\n# TYPE obsd_go_cgo_calls_total counter\nobsd_go_cgo_calls_total %d\n", runtime.NumCgoCall())
	fmt.Fprintf(b, "# HELP obsd_go_maxprocs GOMAXPROCS.\n# TYPE obsd_go_maxprocs gauge\nobsd_go_maxprocs %d\n", runtime.GOMAXPROCS(0))
}

// hotWriter buffers the start of a hot read so a query error can still
// become a status code, and streams the rest once the response grows: a
// large hot read no longer materializes in memory before it is sent.
// Small responses keep the X-Obsd-Rows header (the querier's "nothing to
// add" shortcut); a streamed response never carries "0".
type hotWriter struct {
	w       http.ResponseWriter
	buf     []byte
	flushed bool
}

func (h *hotWriter) Write(p []byte) (int, error) {
	if h.flushed {
		return h.w.Write(p)
	}
	if len(h.buf)+len(p) <= 64<<10 {
		h.buf = append(h.buf, p...)
		return len(p), nil
	}
	h.start()
	if _, err := h.w.Write(h.buf); err != nil {
		return 0, err
	}
	h.buf = nil
	return h.w.Write(p)
}

func (h *hotWriter) start() {
	if h.flushed {
		return
	}
	h.w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
	h.w.WriteHeader(http.StatusOK)
	h.flushed = true
}

// finish sends a small buffered response with its row count.
func (h *hotWriter) finish(rows int64) error {
	if h.flushed {
		return nil
	}
	h.w.Header().Set("Content-Type", "application/vnd.apache.arrow.stream")
	h.w.Header().Set("X-Obsd-Rows", strconv.FormatInt(rows, 10))
	h.w.WriteHeader(http.StatusOK)
	_, err := h.w.Write(h.buf)
	h.flushed = true
	return err
}

func (s *Server) serveHot(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	v, err := strconv.ParseInt(q.Get("version"), 10, 64)
	if err != nil {
		http.Error(w, "version: "+err.Error(), http.StatusBadRequest)
		return
	}
	from := int64(math.MinInt64)
	if f := q.Get("from"); f != "" {
		if from, err = strconv.ParseInt(f, 10, 64); err != nil {
			http.Error(w, "from: "+err.Error(), http.StatusBadRequest)
			return
		}
	}
	var f store.RemoteFilter
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&f); err != nil && err != io.EOF {
		http.Error(w, "filter: "+err.Error(), http.StatusBadRequest)
		return
	}
	// Buffer the start: an error before the response grows still becomes a
	// status code; past 64 KiB the stream goes straight to the client.
	hw := &hotWriter{w: w}
	rows, err := s.Store.ServeHot(r.Context(), hw, q.Get("table"), v, from, f)
	if err != nil {
		if hw.flushed {
			// The status is already sent; a truncated stream fails the
			// client's read, which is the honest outcome.
			s.log.Warn("hot read failed mid-stream", "err", err)
			return
		}
		code := http.StatusInternalServerError
		if errors.Is(err, store.ErrHotGone) {
			code = http.StatusConflict
		}
		http.Error(w, err.Error(), code)
		return
	}
	if err := hw.finish(rows); err != nil {
		s.log.Warn("hot read response", "err", err)
	}
}

// writeDuckDBMemory reports DuckDB's own memory by tag (buffer pool use
// such as in-memory hot tables, query state, Parquet reads). It is C memory
// that GOMEMLIMIT neither sees nor bounds.
func (s *Server) writeDuckDBMemory(ctx context.Context, b *strings.Builder) {
	rows, err := s.Store.DB.QueryContext(ctx, "SELECT tag, memory_usage_bytes, temporary_storage_bytes FROM duckdb_memory()")
	if err != nil {
		return
	}
	defer rows.Close()
	fmt.Fprintf(b, "# HELP obsd_duckdb_memory_bytes DuckDB memory by tag.\n# TYPE obsd_duckdb_memory_bytes gauge\n")
	var spill strings.Builder
	for rows.Next() {
		var tag string
		var mem, tmp int64
		if rows.Scan(&tag, &mem, &tmp) != nil {
			return
		}
		fmt.Fprintf(b, "obsd_duckdb_memory_bytes{tag=%q} %d\n", strings.ToLower(tag), mem)
		fmt.Fprintf(&spill, "obsd_duckdb_temporary_storage_bytes{tag=%q} %d\n", strings.ToLower(tag), tmp)
	}
	fmt.Fprintf(b, "# HELP obsd_duckdb_temporary_storage_bytes DuckDB data spilled to disk by tag.\n# TYPE obsd_duckdb_temporary_storage_bytes gauge\n%s", spill.String())
}
