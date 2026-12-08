//go:build duckdb_arrow

package scraper_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/scraper"
	"github.com/novirmor/obsd/internal/store"
)

func openScraperTestStore(t *testing.T) (*store.Store, *ingest.Service) {
	t.Helper()
	t.Setenv("OBSD_WAL_DIR", "off")
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "cat.sqlite")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.Open(context.Background(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close(context.Background()) })
	return st, ingest.NewService(cfg, st, log)
}

func TestScraperPullsExporterAndReloads(t *testing.T) {
	exp1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "# HELP app_requests_total Total requests\n# TYPE app_requests_total counter\napp_requests_total{env=\"prod\",drop_me=\"x\"} 42\n")
	}))
	defer exp1.Close()

	exp2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "# TYPE exp2_up gauge\nexp2_up 1\n")
	}))
	defer exp2.Close()

	st, svc := openScraperTestStore(t)
	cfgPath := filepath.Join(t.TempDir(), "prometheus.yml")
	target1 := strings.TrimPrefix(exp1.URL, "http://")
	target2 := strings.TrimPrefix(exp2.URL, "http://")

	writeCfg := func(jobs string) {
		if err := os.WriteFile(cfgPath, []byte(jobs), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeCfg(fmt.Sprintf(`global:
  scrape_interval: 100ms
scrape_configs:
  - job_name: exp1
    static_configs:
      - targets: [%q]
    metric_relabel_configs:
      - regex: drop_me
        action: labeldrop
`, target1))

	r, err := scraper.New(cfgPath, false, scraper.NewIngestAppendable(svc, "default"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("scraper.New: %v", err)
	}
	if err := r.Start(); err != nil {
		t.Fatalf("r.Start: %v", err)
	}
	defer r.Stop()

	ctx := t.Context()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_ = st.Flush(ctx)
		var n int
		if st.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_series WHERE metric_name = 'app_requests_total'").Scan(&n) == nil && n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for exp1 scraped metric in lake; targets=%+v", r.TargetsSnapshot())
		}
		time.Sleep(100 * time.Millisecond)
	}

	snap := r.TargetsSnapshot()
	raw, _ := json.Marshal(snap)
	if !strings.Contains(string(raw), `"health":"up"`) {
		t.Fatalf("expected active target health=up in TargetsSnapshot, got %s", string(raw))
	}

	// Reload config to add exp2.
	writeCfg(fmt.Sprintf(`global:
  scrape_interval: 100ms
scrape_configs:
  - job_name: exp1
    static_configs:
      - targets: [%q]
  - job_name: exp2
    static_configs:
      - targets: [%q]
`, target1, target2))
	if err := r.Reload(); err != nil {
		t.Fatalf("r.Reload: %v", err)
	}
	if len(r.Config().ScrapeConfigs) != 2 {
		t.Fatalf("expected 2 scrape configs after reload, got %d", len(r.Config().ScrapeConfigs))
	}

	deadline = time.Now().Add(5 * time.Second)
	for {
		_ = st.Flush(ctx)
		var n int
		if st.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_series WHERE metric_name = 'exp2_up'").Scan(&n) == nil && n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for exp2 scraped metric after Reload")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestScraperFileSD(t *testing.T) {
	exp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "# TYPE filesd_gauge gauge\nfilesd_gauge 7\n")
	}))
	defer exp.Close()

	st, svc := openScraperTestStore(t)
	dir := t.TempDir()
	targetsPath := filepath.Join(dir, "targets.json")
	targetAddr := strings.TrimPrefix(exp.URL, "http://")
	if err := os.WriteFile(targetsPath, fmt.Appendf(nil, `[{"targets":[%q],"labels":{"sd":"file"}}]`, targetAddr), 0o600); err != nil {
		t.Fatal(err)
	}

	cfgPath := filepath.Join(dir, "prometheus.yml")
	if err := os.WriteFile(cfgPath, fmt.Appendf(nil, `global:
  scrape_interval: 100ms
scrape_configs:
  - job_name: file_sd_job
    file_sd_configs:
      - files: [%q]
`, targetsPath), 0o600); err != nil {
		t.Fatal(err)
	}

	r, err := scraper.New(cfgPath, false, scraper.NewIngestAppendable(svc, "default"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("scraper.New: %v", err)
	}
	if err := r.Start(); err != nil {
		t.Fatalf("r.Start: %v", err)
	}
	defer r.Stop()

	ctx := t.Context()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_ = st.Flush(ctx)
		var n int
		if st.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.metrics_series WHERE metric_name = 'filesd_gauge'").Scan(&n) == nil && n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for file_sd scraped metric; stats=(samples=%d series=%d rejected=%d reqs=%d) targets=%+v",
				svc.Stats.Samples.Load(), svc.Stats.Series.Load(), svc.Stats.Rejected.Load(), svc.Stats.Requests.Load(), r.TargetsSnapshot())
		}
		time.Sleep(100 * time.Millisecond)
	}
}
