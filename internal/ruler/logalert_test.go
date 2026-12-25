package ruler_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	promconfig "github.com/prometheus/prometheus/config"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ruler"
	"github.com/novirmor/obsd/internal/scraper"
	"github.com/novirmor/obsd/internal/server"
)

// A LogQL alert reaches Alertmanager, from the local engine and through the
// Loki API, next to a normal Prometheus rule file.
func TestLogAlertReachesAlertmanager(t *testing.T) {
	am := newMockAlertmanager()
	defer am.srv.Close()
	const query = `sum by (service_name) (count_over_time({service_name=~"shop-.*"} |= "boom" [5m])) > 1`
	dir := t.TempDir()
	for name, body := range map[string]string{
		"rules.yml": "groups:\n- name: g\n  interval: 200ms\n  rules:\n  - {record: one, expr: vector(1)}\n",
		"logs.yml": fmt.Sprintf(`groups:
- name: g
  interval: 200ms
  rules:
  - alert: ErrorLines
    expr: %q
    annotations: {summary: "{{ $labels.service_name }}: {{ $value }} lines"}
`, query),
		"ruler.yml": fmt.Sprintf("rule_files: ['*.yml']\nalerting:\n  alertmanagers:\n  - static_configs: [{targets: [%q]}]\n", strings.TrimPrefix(am.srv.URL, "http://")),
	} {
		if name == "ruler.yml" {
			body = strings.Replace(body, "'*.yml'", "'rules.yml', 'l*.yml'", 1) // also matches the log file
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("OBSD_WAL_DIR", "off")
	t.Setenv("OBSD_RULE_LOG_FILES", "logs.yml")
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Roles = []string{"ingest", "query"}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.Type, cfg.Storage.Catalog.DSN = "sqlite", filepath.Join(dir, "cat.sqlite")
	log := slog.New(slog.DiscardHandler)
	srv, err := server.New(t.Context(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Store.Close(context.Background()) }()
	api := httptest.NewServer(srv.Handler())
	defer api.Close()

	for name, src := range map[string]ruler.Source{
		"local":  ruler.LocalSource(srv.PromQL, srv.LogQL, "default"),
		"remote": ruler.RemoteSource(api.URL, "", "", nil),
	} {
		t.Run(name, func(t *testing.T) {
			am.mu.Lock()
			am.bodies = nil
			am.mu.Unlock()
			r, err := ruler.New(ruler.Options{
				ConfigPath: filepath.Join(dir, "ruler.yml"), Source: src,
				Appendable: scraper.NewIngestAppendable(srv.Ingest, "default"),
				Persistent: func(*promconfig.Config) bool { return true }, ExternalURL: "http://obsd.example", Log: log,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Start(); err != nil {
				t.Fatal(err)
			}
			defer r.Stop()
			// An alert sent before Alertmanager is discovered is repeated only
			// after a minute, so the lines come after that.
			waitFor(t, "Alertmanager is discovered", 10*time.Second, func() bool {
				b, err := json.Marshal(r.AlertmanagersSnapshot())
				return err == nil && strings.Contains(string(b), strings.TrimPrefix(am.srv.URL, "http://"))
			})
			now := time.Now().UnixNano()
			push := fmt.Sprintf(`{"streams":[{"stream":{"service_name":%q},"values":[["%d","boom 1"],["%d","fine"],["%d","boom 2"]]}]}`, "shop-"+name, now-3, now-2, now-1)
			resp, err := http.Post(api.URL+"/loki/api/v1/push", "application/json", strings.NewReader(push))
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				t.Fatalf("push: %s", resp.Status)
			}
			waitFor(t, "the alert arrives", 20*time.Second, func() bool { return am.hasAlert("shop-" + name) })
			am.mu.Lock()
			body := am.bodies[len(am.bodies)-1]
			am.mu.Unlock()
			type alert struct {
				Annotations  map[string]string
				GeneratorURL string
			}
			var alerts []alert
			if err := json.Unmarshal([]byte(body), &alerts); err != nil || len(alerts) == 0 {
				t.Fatalf("%v: %s", err, body)
			}
			i := slices.IndexFunc(alerts, func(a alert) bool { return strings.HasPrefix(a.Annotations["summary"], "shop-"+name) })
			if i < 0 {
				t.Fatalf("no alert for this case: %s", body)
			}
			if got := alerts[i].Annotations["summary"]; got != "shop-"+name+": 2 lines" {
				t.Errorf("summary %q", got)
			}
			if want := "http://obsd.example/loki/api/v1/query?query=" + url.QueryEscape(query); alerts[i].GeneratorURL != want {
				t.Errorf("link %q, want %q", alerts[i].GeneratorURL, want)
			}
			rules, err := json.Marshal(r.RulesSnapshot(""))
			if err != nil {
				t.Fatal(err)
			}
			if s := string(rules); strings.Contains(s, "__logql__") || strings.Count(s, `"ErrorLines"`) < 1 || !strings.Contains(s, `"one"`) {
				t.Errorf("rules API: %s", s)
			}
		})
	}
}
