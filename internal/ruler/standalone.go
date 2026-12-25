package ruler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote"
	tsdbagent "github.com/prometheus/prometheus/tsdb/agent"

	"github.com/novirmor/obsd/internal/access"
	"github.com/novirmor/obsd/internal/adminport"
	"github.com/novirmor/obsd/internal/config"
)

// NoopAppendable returns a storage.AppendableV2 that discards all writes
// (used when running alerting-only rules without remote_write or ingest).
func NoopAppendable() storage.AppendableV2 {
	return noopAppendable{}
}

type noopAppendable struct{}

func (noopAppendable) AppenderV2(context.Context) storage.AppenderV2 { return noopAppender{} }

type noopAppender struct{}

func (noopAppender) Append(ref storage.SeriesRef, _ labels.Labels, _, _ int64, _ float64, _ *histogram.Histogram, _ *histogram.FloatHistogram, _ storage.AppendV2Options) (storage.SeriesRef, error) {
	return ref, nil
}
func (noopAppender) Commit() error   { return nil }
func (noopAppender) Rollback() error { return nil }

// Standalone runs a lightweight remote Prometheus Ruler (-roles rule) with
// zero DuckDB or Parquet footprint, querying a remote Prometheus API and
// optionally shipping recording rules via Remote Write 2.0/1.0.
type Standalone struct {
	cfg         *config.Config
	log         *slog.Logger
	reg         *prometheus.Registry
	adminListen string // OBSD_ADMIN_LISTEN
	access      *access.Access
	rs          *remote.Storage
	db          *tsdbagent.DB
	runner      *Runner
	ready       atomic.Bool
	closeMu     sync.Mutex
	closed      bool
}

// NewStandalone constructs a standalone remote Ruler from cfg and OBSD_RULE_CONFIG / OBSD_RULE_QUERY_URL.
func NewStandalone(cfg *config.Config, log *slog.Logger) (*Standalone, error) {
	cfgPath := os.Getenv("OBSD_RULE_CONFIG")
	if cfgPath == "" {
		return nil, errors.New("rule role requires OBSD_RULE_CONFIG or -rule-config")
	}
	queryURL := os.Getenv("OBSD_RULE_QUERY_URL")
	if queryURL == "" {
		return nil, errors.New("standalone rule role requires OBSD_RULE_QUERY_URL")
	}
	extURL := os.Getenv("OBSD_RULE_EXTERNAL_URL")
	if extURL == "" {
		extURL = "http://localhost:9090"
	}
	tenant := os.Getenv("OBSD_RULE_TENANT")
	if tenant == "" {
		tenant = cfg.Auth.DefaultTenant
	}

	adminListen, err := adminport.FromEnv()
	if err != nil {
		return nil, err
	}
	acc, err := access.FromEnv(cfg, log)
	if err != nil {
		return nil, err
	}
	reg := prometheus.NewRegistry()
	source := RemoteSource(queryURL, tenant, cfg.Auth.TenantHeader,
		acc.Client(http.DefaultTransport.(*http.Transport).Clone(), access.Read, 30*time.Second))

	walDir := resolveRuleWALDir(cfg)
	if err := os.MkdirAll(walDir, 0o750); err != nil {
		return nil, fmt.Errorf("create ruler wal dir %s: %w", walDir, err)
	}
	// The last three flags are type-and-unit labels, metadata WAL records (on in
	// opts below) and start-timestamp storage.
	rs := remote.NewStorage(log, reg, func() (int64, error) { return 0, nil }, walDir, 15*time.Second, nil, false, true, false)
	opts := tsdbagent.DefaultOptions()
	opts.EnableMetadataWALRecords = true
	opts.NoLockfile = false
	db, err := tsdbagent.Open(log, reg, rs, walDir, opts)
	if err != nil {
		_ = rs.Close()
		return nil, fmt.Errorf("open ruler wal db: %w", err)
	}
	db.SetWriteNotified(rs)

	runner, err := New(Options{
		ConfigPath: cfgPath, Source: source, Appendable: db,
		Persistent:  func(c *promconfig.Config) bool { return len(c.RemoteWriteConfigs) > 0 },
		ExternalURL: extURL, Registerer: reg, Log: log,
	})
	if err != nil {
		_ = db.Close()
		_ = rs.Close()
		return nil, err
	}
	if err := rs.ApplyConfig(runner.Config()); err != nil {
		runner.Stop()
		_ = db.Close()
		_ = rs.Close()
		return nil, fmt.Errorf("apply remote_write config: %w", err)
	}

	return &Standalone{
		cfg:         cfg,
		adminListen: adminListen,
		access:      acc,
		log:         log,
		reg:         reg,
		rs:          rs,
		db:          db,
		runner:      runner,
	}, nil
}

func resolveRuleWALDir(cfg *config.Config) string {
	if v := os.Getenv("OBSD_WAL_DIR"); v != "" && v != "off" {
		return v
	}
	base := cfg.Storage.LocalDataPath
	if base == "" {
		base = "data"
	}
	return filepath.Join(base, "ruler-wal")
}

// Start launches rule evaluation and Alertmanager notification loops.
func (s *Standalone) Start() error {
	if err := s.runner.Start(); err != nil {
		return err
	}
	s.ready.Store(true)
	return nil
}

// Reload reloads the rule config and updates remote_write and Alertmanager targets.
func (s *Standalone) Reload() error {
	if err := s.runner.Reload(); err != nil {
		return err
	}
	return s.rs.ApplyConfig(s.runner.Config())
}

// Handler serves the main listener's routes: all of them without an admin
// listener.
func (s *Standalone) Handler() http.Handler {
	return s.guard(s.routes().Main)
}

// guard asks for the tokens of the ruler's routes.
func (s *Standalone) guard(h http.Handler) http.Handler {
	admin := http.NewServeMux()
	s.registerAdmin(admin)
	return s.access.Guard(access.Classifier(admin, http.NewServeMux()), h)
}

func (s *Standalone) registerAdmin(mux *http.ServeMux) {
	mux.HandleFunc("POST /-/reload", s.handleReload)
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.reg, promhttp.HandlerOpts{}))
}

// routes registers the ruler's HTTP routes. OBSD_ADMIN_LISTEN moves
// /-/reload and /metrics to a listener of their own.
func (s *Standalone) routes() adminport.Routes {
	rt := adminport.New(s.adminListen)
	rt.Both("GET /ready", s.handleReady)
	rt.Both("GET /-/healthy", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	s.registerAdmin(rt.Admin)
	rt.Main.HandleFunc("GET /api/v1/rules", func(w http.ResponseWriter, r *http.Request) {
		writeSuccessJSON(w, s.runner.RulesSnapshot(r.URL.Query().Get("type")))
	})
	rt.Main.HandleFunc("GET /api/v1/alerts", func(w http.ResponseWriter, _ *http.Request) {
		writeSuccessJSON(w, s.runner.AlertsSnapshot())
	})
	rt.Main.HandleFunc("GET /api/v1/alertmanagers", func(w http.ResponseWriter, _ *http.Request) {
		writeSuccessJSON(w, s.runner.AlertmanagersSnapshot())
	})
	return rt
}

func (s *Standalone) handleReady(w http.ResponseWriter, _ *http.Request) {
	if !s.ready.Load() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Standalone) handleReload(w http.ResponseWriter, _ *http.Request) {
	if err := s.Reload(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("reloaded\n"))
}

func writeSuccessJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": "success",
		"data":   data,
	})
}

// Run starts the HTTP server, rule loops, and SIGHUP reloader until ctx is cancelled.
func (s *Standalone) Run(ctx context.Context) error {
	if err := s.Start(); err != nil {
		return err
	}
	servers := s.routes().Servers(s.cfg.Server.HTTPListen, s.adminListen, func(addr string, h http.Handler) *http.Server {
		return &http.Server{Addr: addr, Handler: s.guard(h), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	})
	errCh := make(chan error, len(servers))
	for _, srv := range servers {
		go func() {
			s.log.Info("ruler listening", "addr", srv.Addr)
			if err := s.access.ListenAndServe(srv); err != nil {
				errCh <- err
			}
		}()
	}

	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	defer signal.Stop(hupCh)

	var runErr error
	for {
		select {
		case <-ctx.Done():
			goto shutdown
		case runErr = <-errCh:
			goto shutdown
		case <-hupCh:
			if err := s.Reload(); err != nil {
				s.log.Error("ruler reload on SIGHUP failed", "err", err)
			}
		}
	}

shutdown:
	s.ready.Store(false)
	sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(sctx)
	}
	if cerr := s.Close(); cerr != nil && runErr == nil {
		runErr = cerr
	}
	return runErr
}

// Close stops rule evaluation and closes remote_write storage and WAL DB.
func (s *Standalone) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.ready.Store(false)
	s.runner.Stop()
	return errors.Join(s.rs.Close(), s.db.Close())
}
