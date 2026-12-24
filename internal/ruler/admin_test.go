package ruler_test

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/ruler"
)

// With OBSD_ADMIN_LISTEN, the standalone ruler serves /metrics and /-/reload only there.
func TestAdminListener(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(cfgPath, []byte("remote_write:\n  - url: http://127.0.0.1:1/api/v1/write\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var addrs [2]string // main, admin
	for i := range addrs {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		addrs[i] = ln.Addr().String()
		ln.Close()
	}
	t.Setenv("OBSD_RULE_CONFIG", cfgPath)
	t.Setenv("OBSD_RULE_QUERY_URL", "http://127.0.0.1:1")
	t.Setenv("OBSD_WAL_DIR", filepath.Join(dir, "wal"))
	t.Setenv("OBSD_ADMIN_LISTEN", addrs[1])
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Roles, cfg.Server.HTTPListen = []string{"rule"}, addrs[0]
	node, err := ruler.NewStandalone(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- node.Run(ctx) }()

	status := func(method, url string) int {
		req, _ := http.NewRequest(method, url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	for i, addr := range addrs {
		for deadline := time.Now().Add(10 * time.Second); status("GET", "http://"+addr+"/ready") != 200; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("listener %d is not ready", i)
			}
		}
	}
	for _, c := range []struct {
		method, path string
		main, admin  int
	}{{"GET", "/metrics", 404, 200}, {"POST", "/-/reload", 404, 200}, {"GET", "/api/v1/rules", 200, 404}} {
		for i, want := range []int{c.main, c.admin} {
			if got := status(c.method, "http://"+addrs[i]+c.path); got != want {
				t.Errorf("%s %s on listener %d: %d, want %d", c.method, c.path, i, got, want)
			}
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
