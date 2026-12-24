package server

import (
	"log/slog"
	"net"
	"os"
	"strings"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/ingest"
)

// spanMetricsFromEnv reads the OBSD_SPAN_METRICS* settings. on is false when
// span metrics are off or this node does not ingest.
func spanMetricsFromEnv(cfg *config.Config, log *slog.Logger) (opt ingest.SpanMetricsOptions, on bool, err error) {
	mode, err := envvar.Enum("OBSD_SPAN_METRICS", "off", "on", "off")
	if err != nil {
		return opt, false, err
	}
	interval, err := envvar.Duration("OBSD_SPAN_METRICS_INTERVAL", 15*time.Second, time.Second, true)
	if err != nil {
		return opt, false, err
	}
	limit, err := envvar.Int("OBSD_SPAN_METRICS_LIMIT", 1000, 1)
	if err != nil {
		return opt, false, err
	}
	opt = ingest.SpanMetricsOptions{Instance: spanMetricsInstance(cfg), Interval: interval, Limit: int(limit), Log: log}
	return opt, mode == "on" && cfg.HasRole("ingest"), nil
}

// spanMetricsInstance names this node's counters: OBSD_NODE_ID, or host:port,
// which stays the same over a restart and differs between nodes on one host.
func spanMetricsInstance(cfg *config.Config) string {
	if id := strings.TrimSpace(os.Getenv("OBSD_NODE_ID")); id != "" {
		return id
	}
	host, err := os.Hostname()
	if err != nil {
		host = "localhost"
	}
	if _, port, err := net.SplitHostPort(cfg.Server.HTTPListen); err == nil {
		return net.JoinHostPort(host, port)
	}
	return host
}

// spanMetricsText renders the self metrics of span metrics, if they are on.
func (s *Server) spanMetricsText(p *promText) {
	if s.Ingest.SpanMetrics == nil {
		return
	}
	st := s.Ingest.SpanMetrics.Statistics()
	p.gauge("obsd_span_metrics_series", "Label combinations span metrics count now, overflow included.", st.Combinations)
	p.counter("obsd_span_metrics_overflow_spans_total", "Spans counted under the overflow series because the tenant reached OBSD_SPAN_METRICS_LIMIT.", st.Overflow)
	p.counter("obsd_span_metrics_write_failures_total", "Failed writes of span metrics; the next write catches up.", st.Failures)
}
