package server_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

// /metrics parses as the Prometheus text format, with one header per
// metric family, and carries the families operators alert on.
func TestMetricsTextFormat(t *testing.T) {
	srv, err := server.New(context.Background(), testutil.Config(t), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Store.Close(context.Background())
	hs := httptest.NewServer(srv.Handler())
	defer hs.Close()
	resp, err := http.Get(hs.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatalf("/metrics is not valid text format: %v", err)
	}
	for _, name := range []string{
		"obsd_hot_buffer_failed", "obsd_hot_backlog_bytes", "obsd_wal_unclean_shutdown",
		"obsd_ingest_write_groups_total", "obsd_promql_results_cache_total", "obsd_build_info",
	} {
		if families[name] == nil {
			t.Errorf("/metrics has no %s", name)
		}
	}
	if got := len(families["obsd_ingest_write_groups_total"].GetMetric()); got != 3 {
		t.Errorf("obsd_ingest_write_groups_total has %d series, want one per signal (3)", got)
	}
}
