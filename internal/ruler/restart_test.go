package ruler_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	promconfig "github.com/prometheus/prometheus/config"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/ruler"
	"github.com/novirmor/obsd/internal/scraper"
	"github.com/novirmor/obsd/internal/server"
)

// alertState returns the state of the only alert and since when it is active.
func alertState(t *testing.T, r *ruler.Runner) (string, time.Time) {
	t.Helper()
	alerts, _ := r.AlertsSnapshot()["alerts"].([]map[string]any)
	if len(alerts) != 1 {
		return "", time.Time{}
	}
	at, _ := alerts[0]["activeAt"].(*time.Time)
	if at == nil {
		return "", time.Time{}
	}
	return fmt.Sprint(alerts[0]["state"]), *at
}

func waitFor(t *testing.T, what string, limit time.Duration, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(limit); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting: %s", what)
		}
	}
}

// An alert that waits for its `for:` time goes on with the wait after a
// restart, of the whole process and of a separate ruler.
func TestAlertWaitSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	rules, ruleCfg := filepath.Join(dir, "rules.yml"), filepath.Join(dir, "ruler.yml")
	for path, body := range map[string]string{
		rules: `groups:
  - name: g
    interval: 200ms
    rules:
      - alert: Broken
        expr: broken > 0
        for: 12s
`,
		ruleCfg: fmt.Sprintf("global: {evaluation_interval: 200ms}\nrule_files: [%q]\n", rules),
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("OBSD_RULE_CONFIG", ruleCfg)
	t.Setenv("OBSD_RULE_FOR_GRACE", "0s")
	log := slog.New(slog.DiscardHandler)

	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%v", remote), func(t *testing.T) {
			t.Parallel()
			data := t.TempDir()
			start := func() (*server.Server, func()) {
				cfg, err := config.LoadPreset("small")
				if err != nil {
					t.Fatal(err)
				}
				cfg.Roles = []string{"ingest", "query", "rule"}
				if remote {
					cfg.Roles = cfg.Roles[:2]
				}
				cfg.Storage.LocalDataPath = filepath.Join(data, "data")
				cfg.Storage.Catalog.Type = "sqlite"
				cfg.Storage.Catalog.DSN = filepath.Join(data, "cat.sqlite")
				srv, err := server.New(t.Context(), cfg, log)
				if err != nil {
					t.Fatal(err)
				}
				return srv, func() { _ = srv.Store.Close(context.Background()) }
			}
			srv, stop := start()
			defer func() { stop() }()
			seed := func() {
				if _, err := srv.Ingest.WriteSeries("default", []ingest.Series{{
					Labels:  model.Labels{{Name: "__name__", Value: "broken"}},
					Samples: []ingest.Sample{{T: time.Now().UnixMilli(), V: 1}},
				}}, nil, 0); err != nil {
					t.Fatal(err)
				}
			}
			seed()
			api := httptest.NewServer(srv.Handler())
			defer api.Close()
			newRuler := func() *ruler.Runner {
				if !remote {
					return srv.Ruler
				}
				r, err := ruler.New(ruler.Options{
					ConfigPath: ruleCfg, Source: ruler.RemoteSource(api.URL, "", "", nil),
					Appendable: scraper.NewIngestAppendable(srv.Ingest, "default"),
					Persistent: func(*promconfig.Config) bool { return true }, Log: log,
				})
				if err != nil {
					t.Fatal(err)
				}
				return r
			}

			r := newRuler()
			if err := r.Start(); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "the alert is pending", 10*time.Second, func() bool {
				state, _ := alertState(t, r)
				return state == "pending"
			})
			time.Sleep(4 * time.Second)
			r.Stop()
			if !remote {
				stop()
				srv, stop = start()
			}
			r = newRuler()
			up := time.Now()
			if err := r.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { r.Stop() }()
			var active time.Time
			// The time obsd was down does not count, as in Prometheus, so about
			// 4 s of the wait are left behind. A new wait would begin after up.
			waitFor(t, "the wait goes on", 5*time.Second, func() bool {
				var state string
				state, active = alertState(t, r)
				return state == "pending" && active.Before(up.Add(-2*time.Second))
			})
			waitFor(t, "the alert fires", 20*time.Second, func() bool {
				state, _ := alertState(t, r)
				return state == "firing"
			})
			if waited := time.Since(active); waited > 14*time.Second {
				t.Errorf("fired %s after it became active, want 12s", waited)
			}
		})
	}
}
