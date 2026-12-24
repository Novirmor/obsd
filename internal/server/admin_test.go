//go:build duckdb_arrow

package server_test

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

// Every route that must leave the main listener when OBSD_ADMIN_LISTEN is set.
var adminRoutes = []string{
	"GET /metrics", "GET /api/v1/status/lake", "POST /-/reload",
	"POST /internal/v1/hot", "POST /internal/v1/ingest/metrics", "POST /internal/v1/ingest/logs", "POST /internal/v1/ingest/traces",
	"POST /api/v1/admin/flush", "POST /api/v1/admin/compact", "POST /api/v1/admin/backup",
}

// A sample of the client APIs, one per protocol and direction.
var clientRoutes = []string{
	"POST /api/v1/write", "GET /api/v1/query", "POST /loki/api/v1/push", "GET /loki/api/v1/labels",
	"GET /api/services", "POST /otlp/v1/traces", "GET /api/v1/targets",
}

func routeStatus(h http.Handler, route string) int {
	method, path, _ := strings.Cut(route, " ")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader("")))
	return rec.Code
}

func newAdminTestServer(t *testing.T, listen string) (main, admin http.Handler) {
	t.Helper()
	dir := t.TempDir()
	scrape := filepath.Join(dir, "scrape.yml")
	if err := os.WriteFile(scrape, []byte("scrape_configs: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OBSD_SCRAPE_CONFIG", scrape)
	t.Setenv("OBSD_BACKUP_DIR", filepath.Join(dir, "backup"))
	t.Setenv("OBSD_ADMIN_LISTEN", listen)
	s, err := server.New(context.Background(), testutil.Config(t), quietLog())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Store.Close(context.Background()) })
	return s.Handlers()
}

func TestAdminRoutesShareTheMainListenerByDefault(t *testing.T) {
	main, admin := newAdminTestServer(t, "")
	if admin != nil {
		t.Fatal("an admin handler without OBSD_ADMIN_LISTEN")
	}
	for _, r := range append(append([]string{"GET /ready"}, adminRoutes...), clientRoutes...) {
		if code := routeStatus(main, r); code == http.StatusNotFound {
			t.Errorf("%s: 404 on the only listener", r)
		}
	}
}

func TestAdminListenerTakesTheAdminRoutes(t *testing.T) {
	main, admin := newAdminTestServer(t, "127.0.0.1:0")
	for _, r := range adminRoutes {
		if code := routeStatus(main, r); code != http.StatusNotFound {
			t.Errorf("%s: %d on the main listener, want 404", r, code)
		}
		if code := routeStatus(admin, r); code == http.StatusNotFound {
			t.Errorf("%s: 404 on the admin listener", r)
		}
	}
	for _, r := range clientRoutes {
		if code := routeStatus(main, r); code == http.StatusNotFound {
			t.Errorf("%s: 404 on the main listener", r)
		}
		if code := routeStatus(admin, r); code != http.StatusNotFound {
			t.Errorf("%s: %d on the admin listener, want 404", r, code)
		}
	}
	for _, h := range []http.Handler{main, admin} {
		if code := routeStatus(h, "GET /-/healthy"); code != http.StatusOK {
			t.Errorf("/-/healthy: %d", code)
		}
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func waitReady(t *testing.T, addr string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		resp, err := http.Get("http://" + addr + "/ready")
		if err != nil {
			continue
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return
		}
	}
	t.Fatalf("%s is not ready", addr)
}

// Run opens both listeners, and a querier reads an ingester's hot data
// through the admin one. A querier sent to the main port must fail, not
// answer without the hot data.
func TestAdminListenerServesSplitMode(t *testing.T) {
	dir, mainAddr, adminAddr := t.TempDir(), freeAddr(t), freeAddr(t)
	cfg := testutil.Config(t)
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.sqlite")
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Server.HTTPListen, cfg.Server.OTLPGRPCListen, cfg.Server.OTLPHTTPListen = mainAddr, "", ""
	icfg, qcfg := *cfg, *cfg
	icfg.Roles, qcfg.Roles = []string{"ingest", "compact"}, []string{"query"}

	t.Setenv("OBSD_WAL_DIR", filepath.Join(dir, "wal"))
	t.Setenv("OBSD_ADMIN_LISTEN", adminAddr)
	t.Setenv("OBSD_ADVERTISE_URL", "http://"+mainAddr) // the wrong port
	var logs strings.Builder
	ing, err := server.New(context.Background(), &icfg, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "OBSD_ADVERTISE_URL has the port of the main listener") {
		t.Error("no warning about the advertised main port")
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ing.Run(ctx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for _, addr := range []string{mainAddr, adminAddr} {
		waitReady(t, addr)
	}
	now := time.Now()
	if _, err := ing.Ingest.WriteSeries("acme", []ingest.Series{{
		Labels:  model.Labels{{Name: "__name__", Value: "up"}},
		Samples: []ingest.Sample{{T: now.UnixMilli(), V: 1}},
	}}, nil, 0); err != nil {
		t.Fatal(err)
	}

	t.Setenv("OBSD_ADMIN_LISTEN", "")
	t.Setenv("OBSD_ADVERTISE_URL", "")
	query := url.Values{"query": {"up"}, "time": {strconv.FormatInt(now.Unix()+1, 10)}}.Encode()
	for addr, want := range map[string]bool{adminAddr: true, mainAddr: false} {
		t.Setenv("OBSD_INGESTER_URLS", "http://"+addr)
		_, c := startSpanMetricsServer(t, &qcfg)
		code, body := c.do("GET", "/api/v1/query?"+query, "", nil, nil)
		if ok := code == http.StatusOK && strings.Contains(string(body), `"1"`); ok != want {
			t.Errorf("querier with %s: %d %s", addr, code, body)
		}
		if !want && code == http.StatusOK {
			t.Error("a querier without access to hot data answered 200")
		}
	}
}
