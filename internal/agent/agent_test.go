//go:build duckdb_arrow

package agent_test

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

	"github.com/novirmor/obsd/internal/agent"
	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/server"
)

func TestAgentScrapesAndShipsRW2(t *testing.T) {
	exp1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "# HELP agent_test_requests_total Total requests\n# TYPE agent_test_requests_total counter\nagent_test_requests_total{env=\"test\"} 42\n")
	}))
	defer exp1.Close()

	exp2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "# TYPE agent_exp2_up gauge\nagent_exp2_up 1\n")
	}))
	defer exp2.Close()

	// Start receiver obsd server (ingest, query).
	obsdDir := t.TempDir()
	t.Setenv("OBSD_WAL_DIR", "off")
	srvCfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	srvCfg.Roles = []string{"ingest", "query"}
	srvCfg.Storage.LocalDataPath = filepath.Join(obsdDir, "data")
	srvCfg.Storage.Catalog.Type = "sqlite"
	srvCfg.Storage.Catalog.DSN = filepath.Join(obsdDir, "cat.sqlite")
	srvCfg.Ingest.FlushInterval = 100 * time.Millisecond

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv, err := server.New(t.Context(), srvCfg, log)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	defer func() { _ = srv.Store.Close(context.Background()) }()

	obsdTS := httptest.NewServer(srv.Handler())
	defer obsdTS.Close()

	// Configure lightweight agent.
	agentDir := t.TempDir()
	promCfgPath := filepath.Join(agentDir, "prometheus.yml")
	target1 := strings.TrimPrefix(exp1.URL, "http://")
	target2 := strings.TrimPrefix(exp2.URL, "http://")

	writePromCfg := func(body string) {
		if err := os.WriteFile(promCfgPath, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writePromCfg(fmt.Sprintf(`global:
  scrape_interval: 100ms
scrape_configs:
  - job_name: app1
    static_configs:
      - targets: [%q]
remote_write:
  - url: %q
    protobuf_message: io.prometheus.write.v2.Request
    queue_config:
      max_samples_per_send: 100
      batch_send_deadline: 100ms
`, target1, obsdTS.URL+"/api/v1/write"))

	t.Setenv("OBSD_SCRAPE_CONFIG", promCfgPath)
	agCfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	agCfg.Roles = []string{"agent"}
	agCfg.Storage.LocalDataPath = filepath.Join(agentDir, "agent-data")

	ag, err := agent.New(agCfg, log)
	if err != nil {
		t.Fatalf("agent.New: %v", err)
	}
	defer func() { _ = ag.Close() }()
	if err := ag.Start(); err != nil {
		t.Fatalf("ag.Start: %v", err)
	}

	waitMetric := func(metric, wantVal string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			_ = srv.Store.Flush(t.Context())
			resp, err := http.Get(obsdTS.URL + "/api/v1/query?query=" + metric)
			if err == nil {
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"`+wantVal+`"`) {
					return
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s=%s via RW2; stats=(reqs=%d samples=%d rejected=%d)",
					metric, wantVal, srv.Ingest.Stats.Requests.Load(), srv.Ingest.Stats.Samples.Load(), srv.Ingest.Stats.Rejected.Load())
			}
			time.Sleep(150 * time.Millisecond)
		}
	}

	waitMetric("agent_test_requests_total", "42")

	// Verify /api/v1/targets on agent handler.
	rec := httptest.NewRecorder()
	ag.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/targets", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/targets status=%d body=%s", rec.Code, rec.Body.String())
	}
	var targetsResp struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &targetsResp); err != nil || targetsResp.Status != "success" {
		t.Fatalf("unexpected /api/v1/targets response: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"health":"up"`) {
		t.Fatalf("expected active target health=up in /api/v1/targets, got %s", rec.Body.String())
	}

	// Verify POST /-/reload adds exp2 and ships its metric via RW 2.0.
	writePromCfg(fmt.Sprintf(`global:
  scrape_interval: 100ms
scrape_configs:
  - job_name: app1
    static_configs:
      - targets: [%q]
  - job_name: app2
    static_configs:
      - targets: [%q]
remote_write:
  - url: %q
    protobuf_message: io.prometheus.write.v2.Request
    queue_config:
      max_samples_per_send: 100
      batch_send_deadline: 100ms
`, target1, target2, obsdTS.URL+"/api/v1/write"))

	reloadRec := httptest.NewRecorder()
	ag.Handler().ServeHTTP(reloadRec, httptest.NewRequest(http.MethodPost, "/-/reload", nil))
	if reloadRec.Code != http.StatusOK {
		t.Fatalf("POST /-/reload status=%d body=%s", reloadRec.Code, reloadRec.Body.String())
	}

	waitMetric("agent_exp2_up", "1")
}
