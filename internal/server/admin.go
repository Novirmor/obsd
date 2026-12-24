package server

import (
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/novirmor/obsd/internal/access"
	"github.com/novirmor/obsd/internal/adminport"
	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/config"
)

// warnAdvertisedURL logs when the URL this node gives its peers cannot reach
// the routes they call: the main port while those are on the admin listener,
// or http while the listeners speak TLS.
func warnAdvertisedURL(cfg *config.Config, adminListen string, tls bool, log *slog.Logger) {
	u, err := url.Parse(strings.TrimSpace(os.Getenv("OBSD_ADVERTISE_URL")))
	if err != nil || u.Host == "" {
		return
	}
	if tls && u.Scheme == "http" {
		log.Warn("OBSD_ADVERTISE_URL is an http URL, but this node's listeners use TLS", "advertise_url", u.Redacted())
	}
	if _, port, err := net.SplitHostPort(cfg.Server.HTTPListen); err == nil && adminListen != "" && port == u.Port() {
		log.Warn("OBSD_ADVERTISE_URL has the port of the main listener, but other nodes need the admin listener",
			"advertise_url", u.Redacted(), "admin_listen", adminListen)
	}
}

// peerClient makes the HTTP clients that call other nodes' admin routes.
func peerClient(a *access.Access) func(*http.Transport) *http.Client {
	return func(base *http.Transport) *http.Client { return a.Client(base, access.Admin, 0) }
}

// registerHealth serves the probes on every listener.
func (s *Server) registerHealth(rt adminport.Routes) {
	rt.Both("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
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
	rt.Both("GET /-/ready", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ready\n")) })
	// A failed hot buffer never recovers in place: report unhealthy so a
	// liveness probe restarts the process and WAL replay recovers the writes.
	rt.Both("GET /-/healthy", func(w http.ResponseWriter, _ *http.Request) {
		if err := s.Store.Failed(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("healthy\n"))
	})
}

// registerAdmin serves operations and the traffic between nodes. Keep these
// routes off networks clients can reach.
func (s *Server) registerAdmin(mux *http.ServeMux) {
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /api/v1/status/lake", func(w http.ResponseWriter, r *http.Request) {
		st, err := s.Store.Stats(r.Context())
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		apiutil.WriteJSON(w, 200, map[string]any{"preset": s.cfg.Preset, "tables": st, "hot_bytes": s.Store.HotBytes(), "hot_rows": s.Store.HotRows()})
	})
	if s.Scraper != nil || s.Ruler != nil {
		mux.HandleFunc("POST /-/reload", func(w http.ResponseWriter, _ *http.Request) {
			if err := s.reloadRunners(); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
		})
	}
	if s.cfg.HasRole("ingest") {
		// Split mode: queriers read the not yet flushed rows from here.
		mux.HandleFunc("POST /internal/v1/hot", s.serveHot)
		mux.HandleFunc("POST /internal/v1/ingest/metrics", s.servePeerMetrics)
		mux.HandleFunc("POST /internal/v1/ingest/logs", s.servePeerLogs)
		mux.HandleFunc("POST /internal/v1/ingest/traces", s.servePeerTraces)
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
	if s.backups.dir != "" {
		mux.HandleFunc("POST /api/v1/admin/backup", s.serveBackup)
	}
}
