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
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/server"
)

func tailServer(t *testing.T) (*server.Server, *httptest.Server) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("OBSD_WAL_DIR", "off")
	t.Setenv("OBSD_TAIL_MAX_CONNECTIONS", "2")
	cfg, err := config.LoadPreset("small")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Roles = []string{"ingest", "query"}
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Storage.Catalog.Type, cfg.Storage.Catalog.DSN = "sqlite", filepath.Join(dir, "cat.sqlite")
	srv, err := server.New(t.Context(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() {
		ts.Close()
		_ = srv.Store.Close(context.Background())
	})
	return srv, ts
}

type logLine struct {
	at   time.Time
	text string
}

func pushTail(t *testing.T, base, env string, lines ...logLine) {
	t.Helper()
	vals := make([][2]string, len(lines))
	for i, l := range lines {
		vals[i] = [2]string{fmt.Sprint(l.at.UnixNano()), l.text}
	}
	body, err := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"service_name": "s", "env": env}, "values": vals}}})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(base+"/loki/api/v1/push", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("push: %s", resp.Status)
	}
}

func dialTail(base, query string, extra url.Values, h http.Header) (*websocket.Conn, int, string) {
	q := url.Values{"query": {query}}
	for k, v := range extra {
		q[k] = v
	}
	c, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(base, "http")+"/loki/api/v1/tail?"+q.Encode(), h) //nolint:bodyclose // the body is a buffer: gorilla/websocket has nothing to close
	if err == nil {
		return c, resp.StatusCode, ""
	}
	if resp == nil {
		return nil, 0, err.Error()
	}
	b, _ := io.ReadAll(resp.Body)
	return nil, resp.StatusCode, string(b)
}

// read collects lines, as "env:text", until n have arrived.
func readTail(t *testing.T, c *websocket.Conn, n int) []string {
	t.Helper()
	var out []string
	for len(out) < n {
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		var m struct {
			Streams []struct {
				Stream map[string]string
				Values [][2]string
			}
		}
		if err := c.ReadJSON(&m); err != nil {
			t.Fatalf("got %q, then %v", out, err)
		}
		for _, s := range m.Streams {
			for _, v := range s.Values {
				out = append(out, s.Stream["env"]+":"+v[1])
			}
		}
	}
	return out
}

func TestLiveTail(t *testing.T) {
	srv, ts := tailServer(t)
	now := time.Now()
	pushTail(t, ts.URL, "a", logLine{now.Add(-3 * time.Second), "old 1"}, logLine{now.Add(-2 * time.Second), "old 2"}, logLine{now.Add(-time.Second), "old 3"})
	c, code, body := dialTail(ts.URL, `{service_name="s"} != "skip"`, url.Values{"limit": {"2"}}, nil)
	if c == nil {
		t.Fatalf("%d %s", code, body)
	}
	defer func() { _ = c.Close() }()
	if got, want := readTail(t, c, 2), []string{"a:old 2", "a:old 3"}; !slices.Equal(got, want) {
		t.Fatalf("history %q, want %q", got, want)
	}

	// New lines, two equal ones among them, each once, also over a flush.
	now = time.Now()
	pushTail(t, ts.URL, "b", logLine{now, "new"}, logLine{now, "new"}, logLine{now, "skip me"})
	if got, want := readTail(t, c, 2), []string{"b:new", "b:new"}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if resp, err := http.Post(ts.URL+"/api/v1/admin/flush", "", nil); err != nil {
		t.Fatal(err)
	} else {
		_ = resp.Body.Close()
	}
	// A line that arrives late, and the third equal one.
	pushTail(t, ts.URL, "b", logLine{now, "new"}, logLine{time.Now(), "last"})
	pushTail(t, ts.URL, "c", logLine{now.Add(-500 * time.Millisecond), "late"})
	got := readTail(t, c, 3)
	slices.Sort(got)
	if want := []string{"b:last", "b:new", "c:late"}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}

	// The limit counts open connections only.
	c2, _, _ := dialTail(ts.URL, `{service_name="s"}`, nil, nil)
	if c2 == nil {
		t.Fatal("no second connection")
	}
	if c3, code, body := dialTail(ts.URL, `{service_name="s"}`, nil, nil); c3 != nil || code != http.StatusTooManyRequests {
		t.Fatalf("third connection: %d %s", code, body)
	}
	_ = c2.Close()
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		resp, err := http.Get(ts.URL + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if strings.Contains(string(b), "\nobsd_tail_connections 1\n") {
			break
		}
		if time.Now().After(end) {
			t.Fatal("the closed connection still counts")
		}
	}

	srv.StopTails()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		_, _, err := c.ReadMessage()
		if err == nil {
			continue
		}
		if !websocket.IsCloseError(err, websocket.CloseGoingAway) {
			t.Errorf("closed with %v, want going away", err)
		}
		break
	}
}

func TestLiveTailRefuses(t *testing.T) {
	_, ts := tailServer(t)
	for name, c := range map[string]struct {
		query string
		extra url.Values
		h     http.Header
		code  int
	}{
		"bad query":    {`{`, nil, nil, 400},
		"metric query": {`count_over_time({a="b"}[1m])`, nil, nil, 400},
		"empty":        {`{a=~".*"}`, nil, nil, 400},
		"delay":        {`{a="b"}`, url.Values{"delay_for": {"9"}}, nil, 400},
		"other origin": {`{a="b"}`, nil, http.Header{"Origin": {"http://evil.example"}}, 403},
	} {
		if conn, code, body := dialTail(ts.URL, c.query, c.extra, c.h); conn != nil || code != c.code {
			t.Errorf("%s: %d %s, want %d", name, code, body, c.code)
		}
	}
	resp, err := http.Get(ts.URL + "/loki/api/v1/tail?query=%7Ba%3D%22b%22%7D")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Errorf("plain GET: %d, want 400", resp.StatusCode)
	}
}
