//go:build duckdb_arrow

package ruler_test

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
	"sync"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/ruler"
	"github.com/novirmor/obsd/internal/server"
)

type mockAlertmanager struct {
	srv    *httptest.Server
	mu     sync.Mutex
	bodies []string
}

func newMockAlertmanager() *mockAlertmanager {
	m := &mockAlertmanager{}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/api/v2/alerts") && r.Method == http.MethodPost {
			b, _ := io.ReadAll(r.Body)
			m.mu.Lock()
			m.bodies = append(m.bodies, string(b))
			m.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	return m
}

func (m *mockAlertmanager) hasAlert(name string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, b := range m.bodies {
		if strings.Contains(b, name) {
			return true
		}
	}
	return false
}

func TestRulerIntegratedRecordingAndAlerting(t *testing.T) {
	am := newMockAlertmanager()
	defer am.srv.Close()
	amTarget := strings.TrimPrefix(am.srv.URL, "http://")

	dir := t.TempDir()
	rulesPath := filepath.Join(dir, "rules.yml")
	ruleCfgPath := filepath.Join(dir, "ruler.yml")

	writeRules := func(body string) {
		if err := os.WriteFile(rulesPath, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeRules(`groups:
  - name: api_rules
    interval: 100ms
    rules:
      - record: job:http_errors:sum
        expr: sum by (job) (http_errors_total)
      - alert: HighErrors
        expr: http_errors_total > 5
        for: 0s
        labels:
          severity: critical
        annotations:
          summary: high errors
`)
	if err := os.WriteFile(ruleCfgPath, fmt.Appendf(nil, `global:
  evaluation_interval: 100ms
rule_files:
  - %q
alerting:
  alertmanagers:
    - static_configs:
        - targets: [%q]
`, rulesPath, amTarget), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("OBSD_WAL_DIR", "off")
	t.Setenv("OBSD_RULE_CONFIG", ruleCfgPath)
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Roles = []string{"ingest", "query", "rule"}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "cat.sqlite")
	cfg.Ingest.FlushInterval = 100 * time.Millisecond

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv, err := server.New(t.Context(), cfg, log)
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	defer func() { _ = srv.Store.Close(context.Background()) }()

	if err := srv.Ruler.Start(); err != nil {
		t.Fatalf("Ruler.Start: %v", err)
	}
	defer srv.Ruler.Stop()

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Wait until Alertmanager SD has synced before seeding the firing metric
	// so the initial Inactive -> Firing transition is never dropped before AM discovery.
	amDeadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(ts.URL + "/api/v1/alertmanagers")
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if strings.Contains(string(b), amTarget) {
				break
			}
		}
		if time.Now().After(amDeadline) {
			t.Fatalf("timed out waiting for Alertmanager %s in /api/v1/alertmanagers", amTarget)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Seed metric http_errors_total{job="api"} = 10.
	nowMs := time.Now().UnixMilli()
	_, err = srv.Ingest.WriteSeries("default", []ingest.Series{{
		Labels: model.Labels{
			{Name: "__name__", Value: "http_errors_total"},
			{Name: "job", Value: "api"},
		}.Normalize(),
		Samples: []ingest.Sample{{T: nowMs, V: 10}},
	}}, nil, 256)
	if err != nil {
		t.Fatalf("WriteSeries: %v", err)
	}

	// Wait for recording rule metric + Alertmanager delivery.
	deadline := time.Now().Add(10 * time.Second)
	for {
		_ = srv.Store.Flush(t.Context())
		resp, err := http.Get(ts.URL + "/api/v1/query?query=job:http_errors:sum")
		var gotRec bool
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			gotRec = resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"10"`)
		}
		if gotRec && am.hasAlert("HighErrors") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for recording rule and alert: gotRec=%v hasAlert=%v", gotRec, am.hasAlert("HighErrors"))
		}
		time.Sleep(150 * time.Millisecond)
	}

	// Verify /api/v1/rules, /api/v1/alerts, /api/v1/alertmanagers.
	for _, ep := range []struct {
		path string
		want string
	}{
		{"/api/v1/rules", `"HighErrors"`},
		{"/api/v1/rules?type=record", `"job:http_errors:sum"`},
		{"/api/v1/alerts", `"firing"`},
		{"/api/v1/alertmanagers", amTarget},
	} {
		resp, err := http.Get(ts.URL + ep.path)
		if err != nil {
			t.Fatalf("GET %s: %v", ep.path, err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(b), ep.want) {
			t.Fatalf("GET %s status=%d want=%q body=%s", ep.path, resp.StatusCode, ep.want, string(b))
		}
	}

	// Verify POST /-/reload loads a newly added recording rule.
	writeRules(`groups:
  - name: api_rules
    interval: 100ms
    rules:
      - record: job:http_errors:sum
        expr: sum by (job) (http_errors_total)
      - record: job:http_errors:double
        expr: sum by (job) (http_errors_total) * 2
      - alert: HighErrors
        expr: http_errors_total > 5
        for: 0s
`)
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/-/reload", nil)
	reloadResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /-/reload: %v", err)
	}
	_ = reloadResp.Body.Close()
	if reloadResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /-/reload status=%d", reloadResp.StatusCode)
	}

	deadline = time.Now().Add(5 * time.Second)
	for {
		_ = srv.Store.Flush(t.Context())
		resp, err := http.Get(ts.URL + "/api/v1/query?query=job:http_errors:double")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"20"`) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for reloaded recording rule job:http_errors:double=20")
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func TestRulerStandaloneRemoteRW2(t *testing.T) {
	am := newMockAlertmanager()
	defer am.srv.Close()
	amTarget := strings.TrimPrefix(am.srv.URL, "http://")

	// Start backend obsd (ingest, query).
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

	// Configure standalone ruler querying obsdTS and pushing RW 2.0 back to obsdTS.
	ruleDir := t.TempDir()
	rulesPath := filepath.Join(ruleDir, "rules.yml")
	ruleCfgPath := filepath.Join(ruleDir, "ruler.yml")
	if err := os.WriteFile(rulesPath, []byte(`groups:
  - name: remote_rules
    interval: 100ms
    rules:
      - record: svc:remote_errors:sum
        expr: sum by (svc) (remote_errors_total)
      - alert: RemoteHighErrors
        expr: remote_errors_total > 5
        for: 0s
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ruleCfgPath, fmt.Appendf(nil, `global:
  evaluation_interval: 100ms
rule_files:
  - %q
alerting:
  alertmanagers:
    - static_configs:
        - targets: [%q]
remote_write:
  - url: %q
    protobuf_message: io.prometheus.write.v2.Request
    queue_config:
      max_samples_per_send: 100
      batch_send_deadline: 100ms
`, rulesPath, amTarget, obsdTS.URL+"/api/v1/write"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("OBSD_RULE_CONFIG", ruleCfgPath)
	t.Setenv("OBSD_RULE_QUERY_URL", obsdTS.URL)
	rlCfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	rlCfg.Roles = []string{"rule"}
	rlCfg.Storage.LocalDataPath = filepath.Join(ruleDir, "ruler-data")

	rl, err := ruler.NewStandalone(rlCfg, log)
	if err != nil {
		t.Fatalf("ruler.NewStandalone: %v", err)
	}
	defer func() { _ = rl.Close() }()
	if err := rl.Start(); err != nil {
		t.Fatalf("rl.Start: %v", err)
	}

	// Wait until Alertmanager SD has synced before seeding the firing metric.
	amDeadline := time.Now().Add(5 * time.Second)
	for {
		rec := httptest.NewRecorder()
		rl.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/alertmanagers", nil))
		if strings.Contains(rec.Body.String(), amTarget) {
			break
		}
		if time.Now().After(amDeadline) {
			t.Fatalf("timed out waiting for Alertmanager %s in standalone /api/v1/alertmanagers", amTarget)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Seed metric into backend obsd.
	nowMs := time.Now().UnixMilli()
	_, err = srv.Ingest.WriteSeries("default", []ingest.Series{{
		Labels: model.Labels{
			{Name: "__name__", Value: "remote_errors_total"},
			{Name: "svc", Value: "checkout"},
		}.Normalize(),
		Samples: []ingest.Sample{{T: nowMs, V: 7}},
	}}, nil, 256)
	if err != nil {
		t.Fatalf("WriteSeries: %v", err)
	}
	_ = srv.Store.Flush(t.Context())

	deadline := time.Now().Add(10 * time.Second)
	for {
		_ = srv.Store.Flush(t.Context())
		resp, err := http.Get(obsdTS.URL + "/api/v1/query?query=svc:remote_errors:sum")
		var gotRec bool
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			gotRec = resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"7"`)
		}
		if gotRec && am.hasAlert("RemoteHighErrors") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for standalone ruler RW2 & alert: gotRec=%v hasAlert=%v", gotRec, am.hasAlert("RemoteHighErrors"))
		}
		time.Sleep(150 * time.Millisecond)
	}

	// Verify standalone /api/v1/rules returns success.
	rec := httptest.NewRecorder()
	rl.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/rules", nil))
	var out struct {
		Status string `json:"status"`
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Status != "success" {
		t.Fatalf("unexpected standalone /api/v1/rules: code=%d body=%s", rec.Code, rec.Body.String())
	}
}
