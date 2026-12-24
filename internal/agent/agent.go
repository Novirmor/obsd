// Package agent runs obsd in lightweight Prometheus Agent mode:
// scraping targets, buffering in a WAL-only tsdb/agent.DB and shipping via
// Prometheus Remote Write (v2 or v1) with zero DuckDB or Parquet footprint.
package agent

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
	"github.com/prometheus/prometheus/scrape"
	"github.com/prometheus/prometheus/storage/remote"
	tsdbagent "github.com/prometheus/prometheus/tsdb/agent"

	"github.com/novirmor/obsd/internal/access"
	"github.com/novirmor/obsd/internal/adminport"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/scraper"
)

type readyScrapeManager struct {
	mu sync.RWMutex
	sm *scrape.Manager
}

func (r *readyScrapeManager) set(sm *scrape.Manager) {
	r.mu.Lock()
	r.sm = sm
	r.mu.Unlock()
}

func (r *readyScrapeManager) Get() (*scrape.Manager, error) {
	r.mu.RLock()
	sm := r.sm
	r.mu.RUnlock()
	if sm == nil {
		return nil, errors.New("scrape manager not ready")
	}
	return sm, nil
}

// Agent coordinates WAL-only TSDB buffering, Prometheus scraping, and Remote Write.
type Agent struct {
	cfg         *config.Config
	log         *slog.Logger
	reg         *prometheus.Registry
	adminListen string // OBSD_ADMIN_LISTEN
	access      *access.Access
	rs          *remote.Storage
	db          *tsdbagent.DB
	runner      *scraper.Runner
	ready       atomic.Bool
	closeMu     sync.Mutex
	closed      bool
}

// New constructs a lightweight Prometheus Agent from cfg without DuckDB or DuckLake.
func New(cfg *config.Config, log *slog.Logger) (*Agent, error) {
	cfgPath := os.Getenv("OBSD_SCRAPE_CONFIG")
	if cfgPath == "" {
		return nil, errors.New("agent role requires OBSD_SCRAPE_CONFIG or -scrape-config")
	}
	adminListen, err := adminport.FromEnv()
	if err != nil {
		return nil, err
	}
	acc, err := access.FromEnv(cfg, log)
	if err != nil {
		return nil, err
	}
	walDir := resolveWALDir(cfg)
	if err := os.MkdirAll(walDir, 0o750); err != nil {
		return nil, fmt.Errorf("create agent wal dir %s: %w", walDir, err)
	}

	reg := prometheus.NewRegistry()
	readySM := &readyScrapeManager{}
	// The last three flags are type-and-unit labels, metadata WAL records (on in
	// opts below) and start-timestamp storage.
	rs := remote.NewStorage(log, reg, func() (int64, error) { return 0, nil }, walDir, 15*time.Second, readySM, false, true, false)

	opts := tsdbagent.DefaultOptions()
	opts.EnableMetadataWALRecords = true
	opts.NoLockfile = false
	db, err := tsdbagent.Open(log, reg, rs, walDir, opts)
	if err != nil {
		_ = rs.Close()
		return nil, fmt.Errorf("open agent wal db: %w", err)
	}
	db.SetWriteNotified(rs)

	runner, err := scraper.NewWithRegistry(cfgPath, true, db, reg, log)
	if err != nil {
		_ = db.Close()
		_ = rs.Close()
		return nil, err
	}
	readySM.set(runner.ScrapeManager())

	if err := rs.ApplyConfig(runner.Config()); err != nil {
		runner.Stop()
		_ = db.Close()
		_ = rs.Close()
		return nil, fmt.Errorf("apply remote_write config: %w", err)
	}

	return &Agent{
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

func resolveWALDir(cfg *config.Config) string {
	if v := os.Getenv("OBSD_WAL_DIR"); v != "" && v != "off" {
		return v
	}
	base := cfg.Storage.LocalDataPath
	if base == "" {
		base = "data"
	}
	return filepath.Join(base, "agent-wal")
}

// Start launches service discovery and scraping loops.
func (a *Agent) Start() error {
	if err := a.runner.Start(); err != nil {
		return err
	}
	a.ready.Store(true)
	return nil
}

// Reload reloads the Prometheus scrape and remote_write configuration.
func (a *Agent) Reload() error {
	if err := a.runner.Reload(); err != nil {
		return err
	}
	return a.rs.ApplyConfig(a.runner.Config())
}

// Handler serves the main listener's routes: all of them without an admin
// listener.
func (a *Agent) Handler() http.Handler {
	return a.guard(a.routes().Main)
}

// guard asks for the tokens of the agent's routes.
func (a *Agent) guard(h http.Handler) http.Handler {
	admin := http.NewServeMux()
	a.registerAdmin(admin)
	return a.access.Guard(access.Classifier(admin, http.NewServeMux()), h)
}

func (a *Agent) registerAdmin(mux *http.ServeMux) {
	mux.HandleFunc("POST /-/reload", a.handleReload)
	mux.Handle("GET /metrics", promhttp.HandlerFor(a.reg, promhttp.HandlerOpts{}))
}

// routes registers the agent's HTTP routes. OBSD_ADMIN_LISTEN moves
// /-/reload and /metrics to a listener of their own.
func (a *Agent) routes() adminport.Routes {
	rt := adminport.New(a.adminListen)
	rt.Both("GET /ready", a.handleReady)
	rt.Both("GET /-/healthy", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	a.registerAdmin(rt.Admin)
	rt.Main.HandleFunc("GET /api/v1/targets", a.handleTargets)
	return rt
}

func (a *Agent) handleReady(w http.ResponseWriter, _ *http.Request) {
	if !a.ready.Load() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (a *Agent) handleReload(w http.ResponseWriter, _ *http.Request) {
	if err := a.Reload(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("reloaded\n"))
}

func (a *Agent) handleTargets(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status": "success",
		"data":   a.runner.TargetsSnapshot(),
	})
}

// Run starts the agent HTTP server, scraper, and SIGHUP reloader until ctx is cancelled.
func (a *Agent) Run(ctx context.Context) error {
	if err := a.Start(); err != nil {
		return err
	}
	servers := a.routes().Servers(a.cfg.Server.HTTPListen, a.adminListen, func(addr string, h http.Handler) *http.Server {
		return &http.Server{Addr: addr, Handler: a.guard(h), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	})
	errCh := make(chan error, len(servers))
	for _, srv := range servers {
		go func() {
			a.log.Info("agent listening", "addr", srv.Addr)
			if err := a.access.ListenAndServe(srv); err != nil {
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
			if err := a.Reload(); err != nil {
				a.log.Error("agent reload on SIGHUP failed", "err", err)
			}
		}
	}

shutdown:
	a.ready.Store(false)
	sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(sctx)
	}
	if cerr := a.Close(); cerr != nil && runErr == nil {
		runErr = cerr
	}
	return runErr
}

// Close stops scraping and closes the remote write storage and WAL DB.
func (a *Agent) Close() error {
	a.closeMu.Lock()
	defer a.closeMu.Unlock()
	if a.closed {
		return nil
	}
	a.closed = true
	a.ready.Store(false)
	a.runner.Stop()
	return errors.Join(a.rs.Close(), a.db.Close())
}
