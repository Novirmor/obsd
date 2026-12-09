package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

func TestIntegratedScraperAndRuler(t *testing.T) {
	exp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "# HELP v020_demo_gauge Demo gauge\n# TYPE v020_demo_gauge gauge\nv020_demo_gauge{env=\"ci\"} 7\n")
	}))
	defer exp.Close()

	var amHits atomic.Int32
	am := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		amHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer am.Close()

	dir := t.TempDir()
	scrapePath := filepath.Join(dir, "scrape.yml")
	rulesPath := filepath.Join(dir, "rules.yml")
	rulerPath := filepath.Join(dir, "ruler.yml")

	scrapeYAML := fmt.Sprintf(`global:
  scrape_interval: 100ms
scrape_configs:
  - job_name: demo
    static_configs:
      - targets: [%q]
`, strings.TrimPrefix(exp.URL, "http://"))
	if err := os.WriteFile(scrapePath, []byte(scrapeYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	rulesYAML := `groups:
  - name: v020_test
    interval: 100ms
    rules:
      - record: v020:demo_gauge:double
        expr: v020_demo_gauge * 2
      - alert: V020DemoHigh
        expr: v020_demo_gauge > 5
        for: 0s
        labels:
          severity: warning
`
	if err := os.WriteFile(rulesPath, []byte(rulesYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	rulerYAML := fmt.Sprintf(`global:
  evaluation_interval: 100ms
rule_files:
  - %q
alerting:
  alertmanagers:
    - static_configs:
        - targets: [%q]
`, rulesPath, strings.TrimPrefix(am.URL, "http://"))
	if err := os.WriteFile(rulerPath, []byte(rulerYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("OBSD_WAL_DIR", "off")
	t.Setenv("OBSD_SCRAPE_CONFIG", scrapePath)
	t.Setenv("OBSD_RULE_CONFIG", rulerPath)

	cfg := testutil.Config(t)
	cfg.Roles = []string{"ingest", "query", "compact", "scrape", "rule"}
	cfg.Ingest.FlushInterval = 100 * time.Millisecond

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	srv, err := server.New(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	defer func() { _ = srv.Store.Close(context.Background()) }()

	if srv.Scraper != nil {
		if err := srv.Scraper.Start(); err != nil {
			t.Fatalf("Scraper.Start: %v", err)
		}
		defer srv.Scraper.Stop()
	}
	if srv.Ruler != nil {
		if err := srv.Ruler.Start(); err != nil {
			t.Fatalf("Ruler.Start: %v", err)
		}
		defer srv.Ruler.Stop()
	}

	hs := httptest.NewServer(srv.Handler())
	defer hs.Close()

	queryProm := func(q string) float64 {
		resp, err := http.Get(hs.URL + "/api/v1/query?query=" + url.QueryEscape(q))
		if err != nil {
			return -1
		}
		defer resp.Body.Close()
		var out struct {
			Data struct {
				Result []struct {
					Value [2]any `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || len(out.Data.Result) == 0 {
			return -1
		}
		s, _ := out.Data.Result[0].Value[1].(string)
		var v float64
		_, _ = fmt.Sscan(s, &v)
		return v
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if queryProm("v020:demo_gauge:double") == 14 && amHits.Load() > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if v := queryProm("v020:demo_gauge:double"); v != 14 {
		t.Fatalf("recorded rule v020:demo_gauge:double = %v, want 14", v)
	}
	if amHits.Load() == 0 {
		t.Fatal("alertmanager did not receive firing alert")
	}

	for _, ep := range []string{"/api/v1/targets", "/api/v1/rules", "/api/v1/alerts"} {
		resp, err := http.Get(hs.URL + ep)
		if err != nil {
			t.Fatalf("GET %s: %v", ep, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", ep, resp.StatusCode)
		}
	}
}
