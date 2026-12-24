//go:build duckdb_arrow

package server_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testcert"
	"github.com/novirmor/obsd/internal/testutil"
)

const (
	readToken      = "read-token-of-everyone"
	writeToken     = "write-token-of-everyone"
	writeAcmeToken = "write-token-of-acme-only"
	adminToken     = "admin-token-for-nodes"
)

func setTokenFiles(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	for env, content := range map[string]string{
		"OBSD_READ_TOKEN_FILE":  readToken,
		"OBSD_WRITE_TOKEN_FILE": writeToken + "\n" + writeAcmeToken + " acme",
		"OBSD_ADMIN_TOKEN_FILE": adminToken,
	} {
		path := filepath.Join(dir, env)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(env, path)
	}
}

// No route answers without a token, an unknown one included, and each token
// opens the routes of its class only.
func TestEveryRouteNeedsItsToken(t *testing.T) {
	setTokenFiles(t)
	for _, listen := range []string{"", "127.0.0.1:0"} {
		t.Run("admin listener "+listen, func(t *testing.T) {
			main, admin := newAdminTestServer(t, listen)
			if admin == nil {
				admin = main
			}
			call := func(h http.Handler, route, token string) int {
				method, path, _ := strings.Cut(route, " ")
				r, _ := http.NewRequest(method, path, strings.NewReader(""))
				if token != "" {
					r.Header.Set("Authorization", "Bearer "+token)
				}
				w := &statusRecorder{header: http.Header{}}
				h.ServeHTTP(w, r)
				return w.status
			}
			check := func(h http.Handler, route string, open ...string) {
				t.Helper()
				if code := call(h, route, ""); code != http.StatusUnauthorized {
					t.Errorf("%s without a token: %d, want 401", route, code)
				}
				for _, token := range []string{readToken, writeToken, adminToken} {
					allowed := false
					for _, o := range open {
						allowed = allowed || o == token
					}
					if code := call(h, route, token); (code != http.StatusForbidden && code != http.StatusUnauthorized) != allowed {
						t.Errorf("%s with %s: %d, want allowed = %v", route, token, code, allowed)
					}
				}
			}
			for _, r := range adminRoutes {
				if r == "GET /metrics" {
					check(admin, r, adminToken, readToken)
					continue
				}
				check(admin, r, adminToken)
			}
			for _, r := range clientRoutes {
				if strings.HasPrefix(r, "POST") {
					check(main, r, writeToken)
				} else {
					check(main, r, readToken)
				}
			}
			for _, h := range []http.Handler{main, admin} {
				check(h, "GET /not/a/route", readToken)
				if code := call(h, "GET /-/healthy", ""); code != http.StatusOK {
					t.Errorf("/-/healthy without a token: %d", code)
				}
			}
		})
	}
}

type statusRecorder struct {
	header http.Header
	status int
}

func (w *statusRecorder) Header() http.Header { return w.header }

func (w *statusRecorder) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return len(b), nil
}

type secureNode struct{ main, admin, grpc, otlp string }

// startSecureNode runs a node of a cluster with every listener open.
func startSecureNode(t *testing.T, dir, id string, roles ...string) secureNode {
	t.Helper()
	n := secureNode{freeAddr(t), freeAddr(t), freeAddr(t), freeAddr(t)}
	cfg := testutil.Config(t)
	cfg.Roles = roles
	cfg.Storage.Catalog.Type = "sqlite"
	cfg.Storage.Catalog.DSN = filepath.Join(dir, "catalog.sqlite")
	cfg.Storage.LocalDataPath = filepath.Join(dir, "data")
	cfg.Server.HTTPListen, cfg.Server.OTLPGRPCListen, cfg.Server.OTLPHTTPListen = n.main, n.grpc, n.otlp
	t.Setenv("OBSD_ADMIN_LISTEN", n.admin)
	t.Setenv("OBSD_NODE_ID", id)
	t.Setenv("OBSD_ADVERTISE_URL", "")
	if roles[0] == "ingest" {
		t.Setenv("OBSD_ADVERTISE_URL", "https://"+n.admin)
	}
	s, err := server.New(context.Background(), cfg, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return n
}

// A split cluster with TLS, tokens and admin listeners: spans are forwarded
// between ingesters, and a querier reads their hot data.
func TestSecureCluster(t *testing.T) {
	dir, certs, mr := t.TempDir(), t.TempDir(), miniredis.RunT(t)
	ca := testcert.NewCA(t)
	ca.Issue(t, certs)
	setTokenFiles(t)
	for k, v := range map[string]string{
		"OBSD_TLS_CERT_FILE": filepath.Join(certs, "tls.crt"), "OBSD_TLS_KEY_FILE": filepath.Join(certs, "tls.key"),
		"OBSD_TLS_CA_FILE": filepath.Join(certs, "ca.crt"), "OBSD_WAL_DIR": "off", "OBSD_REDIS_ADDR": mr.Addr(),
		"OBSD_LEASE_HEARTBEAT": "100ms", "OBSD_LEASE_TTL": "2s", "OBSD_PEER_FORWARD_TIMEOUT": "5s",
	} {
		t.Setenv(k, v)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca.PEM)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}, Timeout: 10 * time.Second}
	do := func(method, addr, path, token string, body []byte) (int, string) {
		t.Helper()
		r, _ := http.NewRequest(method, "https://"+addr+path, bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/x-protobuf")
		r.Header.Set("X-Scope-OrgID", "acme")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	nodes := []secureNode{startSecureNode(t, dir, "ing-0", "ingest"), startSecureNode(t, dir, "ing-1", "ingest")}
	querier := startSecureNode(t, dir, "query-0", "query")
	for _, addr := range []string{nodes[0].main, nodes[0].admin, nodes[1].main, nodes[1].admin, querier.main, querier.admin} {
		deadline := time.Now().Add(10 * time.Second)
		for {
			if resp, err := client.Get("https://" + addr + "/ready"); err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s is not ready", addr)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if resp, err := http.Get("http://" + nodes[0].main + "/ready"); err == nil {
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Error("the listener also answers plain HTTP")
		}
	}

	// OTLP over gRPC, with a token of one tenant.
	conn, err := grpc.NewClient(nodes[0].grpc, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots})))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	export := func(token, tenant string, td ptrace.Traces) codes.Code {
		md := metadata.MD{}
		if token != "" {
			md.Set("authorization", "Bearer "+token)
		}
		if tenant != "" {
			md.Set("x-scope-orgid", tenant)
		}
		_, err := ptraceotlp.NewGRPCClient(conn).Export(metadata.NewOutgoingContext(t.Context(), md), ptraceotlp.NewExportRequestFromTraces(td))
		return status.Code(err)
	}
	now := time.Now()
	time.Sleep(300 * time.Millisecond) // both ingesters have seen each other's heartbeat
	for _, c := range []struct {
		token, tenant string
		want          codes.Code
	}{
		{"", "acme", codes.Unauthenticated},
		{readToken, "acme", codes.PermissionDenied},
		{writeAcmeToken, "other", codes.PermissionDenied},
		{writeAcmeToken, "", codes.OK}, // the token selects the tenant
	} {
		if got := export(c.token, c.tenant, spanBatch("grpc", "op", 1, 40, 0, now)); got != c.want {
			t.Errorf("gRPC with %q for %q: %v, want %v", c.token, c.tenant, got, c.want)
		}
	}
	// OTLP over HTTP on its own listener.
	body, err := ptraceotlp.NewExportRequestFromTraces(spanBatch("http", "op", 2, 40, 0, now)).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	for token, want := range map[string]int{"": 401, readToken: 403, writeToken: 200} {
		if code, b := do("POST", nodes[1].otlp, "/v1/traces", token, body); code != want {
			t.Errorf("OTLP/HTTP with %q: %d %s, want %d", token, code, b, want)
		}
	}

	forwarded := 0
	for _, n := range nodes {
		_, text := do("GET", n.admin, "/metrics", adminToken, nil)
		for line := range strings.Lines(text) {
			if v, ok := strings.CutPrefix(line, `obsd_peer_forward_requests_total{signal="traces",result="ok"} `); ok {
				k, _ := strconv.Atoi(strings.TrimSpace(v))
				forwarded += k
			}
		}
	}
	if forwarded == 0 {
		t.Error("the ingesters forwarded nothing to each other")
	}
	for service, want := range map[string]int{"grpc": 40, "http": 40} {
		q := url.Values{
			"service": {service}, "limit": {"100"},
			"start": {fmt.Sprint(now.Add(-time.Minute).UnixMicro())}, "end": {fmt.Sprint(now.Add(time.Minute).UnixMicro())},
		}
		code, b := do("GET", querier.main, "/api/traces?"+q.Encode(), readToken, nil)
		if got := strings.Count(b, `"operationName":"op"`); code != http.StatusOK || got != want {
			t.Errorf("querier: %d, %d hot spans of %s, want %d: %.300s", code, got, service, want, b)
		}
	}
}
