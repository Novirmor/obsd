package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/api/prom"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ruler"
	"github.com/novirmor/obsd/internal/scraper"
)

func (s *Server) initRuler(cfg *config.Config, log *slog.Logger) error {
	ruleCfg := os.Getenv("OBSD_RULE_CONFIG")
	if cfg.HasRole("rule") && ruleCfg == "" {
		return errors.New("OBSD_RULE_CONFIG (or -rule-config) is required for the rule role")
	}
	if ruleCfg == "" || !cfg.HasRole("rule") {
		return nil
	}
	tenant := os.Getenv("OBSD_RULE_TENANT")
	if tenant == "" {
		tenant = cfg.Auth.DefaultTenant
	}
	extURL := os.Getenv("OBSD_RULE_EXTERNAL_URL")
	if extURL == "" {
		extURL = "http://localhost:9090"
	}
	queryFn := ruler.LocalQueryFunc(s.PromQL, tenant)
	if qURL := os.Getenv("OBSD_RULE_QUERY_URL"); qURL != "" {
		queryFn = ruler.RemoteQueryFunc(qURL, tenant, cfg.Auth.TenantHeader, nil)
	}
	app := ruler.NoopAppendable()
	if cfg.HasRole("ingest") {
		app = scraper.NewIngestAppendable(s.Ingest, tenant)
	}
	rl, err := ruler.New(ruleCfg, queryFn, app, extURL, log)
	if err != nil {
		return err
	}
	s.Ruler = rl
	return nil
}

func (s *Server) registerScraperAndRuler(mux *http.ServeMux, pa *prom.API) {
	if s.Scraper != nil {
		pa.Targets = s.Scraper.TargetsSnapshot
		if !s.cfg.HasRole("query") {
			mux.HandleFunc("GET /api/v1/targets", func(w http.ResponseWriter, _ *http.Request) {
				apiutil.WriteJSON(w, http.StatusOK, map[string]any{"status": "success", "data": s.Scraper.TargetsSnapshot()})
			})
		}
	}
	if s.Ruler != nil {
		pa.Rules = s.Ruler.RulesSnapshot
		pa.Alerts = s.Ruler.AlertsSnapshot
		pa.Alertmanagers = s.Ruler.AlertmanagersSnapshot
		if !s.cfg.HasRole("query") {
			mux.HandleFunc("GET /api/v1/rules", func(w http.ResponseWriter, r *http.Request) {
				apiutil.WriteJSON(w, http.StatusOK, map[string]any{"status": "success", "data": s.Ruler.RulesSnapshot(r.URL.Query().Get("type"))})
			})
			mux.HandleFunc("GET /api/v1/alerts", func(w http.ResponseWriter, _ *http.Request) {
				apiutil.WriteJSON(w, http.StatusOK, map[string]any{"status": "success", "data": s.Ruler.AlertsSnapshot()})
			})
			mux.HandleFunc("GET /api/v1/alertmanagers", func(w http.ResponseWriter, _ *http.Request) {
				apiutil.WriteJSON(w, http.StatusOK, map[string]any{"status": "success", "data": s.Ruler.AlertmanagersSnapshot()})
			})
		}
	}
	if s.Scraper != nil || s.Ruler != nil {
		mux.HandleFunc("POST /-/reload", func(w http.ResponseWriter, _ *http.Request) {
			if err := s.reloadRunners(); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
	}
}

func (s *Server) reloadRunners() error {
	if s.Scraper != nil {
		if err := s.Scraper.Reload(); err != nil {
			return err
		}
	}
	if s.Ruler != nil {
		if err := s.Ruler.Reload(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) watchReloadSIGHUP(ctx context.Context) {
	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	defer signal.Stop(hupCh)
	for {
		select {
		case <-ctx.Done():
			return
		case <-hupCh:
			if err := s.reloadRunners(); err != nil {
				s.log.Error("reload config on SIGHUP", "err", err)
			}
		}
	}
}
