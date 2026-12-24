package access

import (
	"bytes"
	"crypto/tls"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
	"github.com/novirmor/obsd/internal/testcert"
)

const (
	readAll   = "read-token-of-everyone"
	readAcme  = "read-token-of-acme-only"
	writeAll  = "write-token-of-everyone"
	writeAcme = "write-token-of-acme-only"
	adminTok  = "admin-token-for-operators"
)

func write(t *testing.T, path, content string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func fromEnv(t *testing.T) (*Access, *bytes.Buffer, error) {
	t.Helper()
	var logs bytes.Buffer
	a, err := FromEnv(&config.Config{}, slog.New(slog.NewTextHandler(&logs, nil)))
	return a, &logs, err
}

func withTokens(t *testing.T) *Access {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("OBSD_READ_TOKEN_FILE", write(t, filepath.Join(dir, "read"), "# readers\n"+readAll+"\n"+readAcme+" acme\n"))
	t.Setenv("OBSD_WRITE_TOKEN_FILE", write(t, filepath.Join(dir, "write"), writeAll+"\r\n\n"+writeAcme+"\tacme\r\n"))
	t.Setenv("OBSD_ADMIN_TOKEN_FILE", write(t, filepath.Join(dir, "admin"), adminTok))
	a, _, err := fromEnv(t)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestOffByDefault(t *testing.T) {
	a, logs, err := fromEnv(t)
	if err != nil || a.TLS() || a.tokens != nil || len(a.GRPCOptions()) != 0 || logs.Len() != 0 {
		t.Fatalf("access without settings: %+v, %v, %s", a, err, logs)
	}
}

func TestGuard(t *testing.T) {
	a := withTokens(t)
	for _, c := range []struct {
		name, auth, tenant string
		class              Class
		status             int
		seen               string // the tenant header the handler gets
	}{
		{"health", "", "", Public, 200, ""},
		{"no token", "", "", Read, 401, ""},
		{"unknown token", "Bearer something-else-entirely", "", Read, 401, ""},
		{"another scheme", "Basic " + readAll, "", Read, 401, ""},
		{"a bare token", readAll, "", Read, 401, ""},
		{"empty bearer", "Bearer ", "", Read, 401, ""},
		{"read", "Bearer " + readAll, "", Read, 200, ""},
		{"scheme in lower case", "bearer " + readAll, "", Read, 200, ""},
		{"read any tenant", "Bearer " + readAll, "other", Read, 200, "other"},
		{"read cannot write", "Bearer " + readAll, "", Write, 403, ""},
		{"read cannot administer", "Bearer " + readAll, "", Admin, 403, ""},
		{"write", "Bearer " + writeAll, "", Write, 200, ""},
		{"write cannot read", "Bearer " + writeAll, "", Read, 403, ""},
		{"admin", "Bearer " + adminTok, "", Admin, 200, ""},
		{"admin cannot read", "Bearer " + adminTok, "", Read, 403, ""},
		{"tied token names its tenant", "Bearer " + readAcme, "", Read, 200, "acme"},
		{"tied token, same tenant", "Bearer " + writeAcme, "acme", Write, 200, "acme"},
		{"tied token, other tenant", "Bearer " + readAcme, "other", Read, 403, ""},
		{"metrics with admin", "Bearer " + adminTok, "", Metrics, 200, ""},
		{"metrics with read", "Bearer " + readAll, "", Metrics, 200, ""},
		{"metrics with a tied token", "Bearer " + readAcme, "", Metrics, 403, ""},
		{"metrics with write", "Bearer " + writeAll, "", Metrics, 403, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			seen := ""
			h := a.Guard(Always(c.class), http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { seen = r.Header.Get("X-Scope-OrgID") }))
			r := httptest.NewRequest("GET", "/x", nil)
			if c.auth != "" {
				r.Header.Set("Authorization", c.auth)
			}
			if c.tenant != "" {
				r.Header.Set("X-Scope-OrgID", c.tenant)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != c.status || seen != c.seen {
				t.Fatalf("status %d, tenant %q; want %d, %q", w.Code, seen, c.status, c.seen)
			}
			if (w.Code == 401) != (w.Header().Get("WWW-Authenticate") != "") {
				t.Error("WWW-Authenticate belongs to a 401 and only to it")
			}
		})
	}
	// A second tenant or token header must not slip past the check.
	r := httptest.NewRequest("GET", "/x", nil)
	r.Header["X-Scope-Orgid"] = []string{"acme", "other"}
	r.Header.Set("Authorization", "Bearer "+readAcme)
	w := httptest.NewRecorder()
	a.Guard(Always(Read), http.NotFoundHandler()).ServeHTTP(w, r)
	if w.Code != 403 {
		t.Errorf("two tenant headers: %d, want 403", w.Code)
	}
}

func TestMissingTokenFileRefusesTheClass(t *testing.T) {
	t.Setenv("OBSD_READ_TOKEN_FILE", write(t, filepath.Join(t.TempDir(), "read"), readAll))
	a, logs, err := fromEnv(t)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "OBSD_ADMIN_TOKEN_FILE") || !strings.Contains(logs.String(), "without TLS") {
		t.Errorf("no warnings about the unset files and missing TLS: %s", logs)
	}
	for _, c := range []Class{Write, Admin} {
		if _, err := a.tokens.check([]string{"Bearer " + readAll}, c); err == nil {
			t.Errorf("class %d is open without a token file", c)
		}
	}
}

func TestBadSettings(t *testing.T) {
	const secret = "a-token-that-stays-secret"
	for name, c := range map[string]struct{ env, content, want string }{
		"empty":        {"OBSD_READ_TOKEN_FILE", "# nothing\n", "has no token"},
		"short":        {"OBSD_READ_TOKEN_FILE", "short\n", "at least 16"},
		"extra field":  {"OBSD_WRITE_TOKEN_FILE", secret + " acme more\n", "line 1"},
		"bad tenant":   {"OBSD_WRITE_TOKEN_FILE", secret + " a|b\n", "invalid tenant"},
		"tied admin":   {"OBSD_ADMIN_TOKEN_FILE", secret + " acme\n", "cannot belong to a tenant"},
		"duplicate":    {"OBSD_READ_TOKEN_FILE", secret + "\n" + secret + " acme\n", "duplicate"},
		"cert alone":   {"OBSD_TLS_CERT_FILE", "x", "must be set together"},
		"CA not a PEM": {"OBSD_TLS_CA_FILE", "x", "no PEM"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(c.env, write(t, filepath.Join(t.TempDir(), "f"), c.content))
			_, _, err := fromEnv(t)
			if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "OBSD_") {
				t.Fatalf("err = %v, want one with %q", err, c.want)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("the error shows the token: %v", err)
			}
		})
	}
}

// A replaced file counts within reloadEvery; a broken one keeps the last
// good tokens.
func TestTokensReload(t *testing.T) {
	a := withTokens(t)
	file := os.Getenv("OBSD_READ_TOKEN_FILE")
	now := time.Now()
	set := a.tokens.sets[Read]
	set.now = func() time.Time { return now }
	allowed := func(token string) bool {
		_, err := a.tokens.check([]string{"Bearer " + token}, Read)
		return err == nil
	}
	const next = "the-next-read-token"
	write(t, file, next)
	if !allowed(readAll) || allowed(next) {
		t.Fatal("reloaded before its time")
	}
	now = now.Add(reloadEvery + time.Second)
	if allowed(readAll) || !allowed(next) {
		t.Fatal("the replaced token still counts, or the new one does not")
	}
	write(t, file, "")
	now = now.Add(reloadEvery + time.Second)
	if !allowed(next) {
		t.Fatal("an empty file removed the last good token")
	}
}

func TestCertificateReloads(t *testing.T) {
	dir := t.TempDir()
	ca := testcert.NewCA(t)
	t.Setenv("OBSD_TLS_CERT_FILE", filepath.Join(dir, "tls.crt"))
	t.Setenv("OBSD_TLS_KEY_FILE", filepath.Join(dir, "tls.key"))
	ca.Issue(t, dir)
	a, _, err := fromEnv(t)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	a.cert.now = func() time.Time { return now }
	leaf := func() []byte {
		c, err := a.serverTLS().GetCertificate(&tls.ClientHelloInfo{})
		if err != nil {
			t.Fatal(err)
		}
		return c.Certificate[0]
	}
	first := leaf()
	ca.Issue(t, dir)
	now = now.Add(reloadEvery + time.Second)
	second := leaf()
	if bytes.Equal(first, second) {
		t.Fatal("the renewed certificate is not served")
	}
	write(t, filepath.Join(dir, "tls.key"), "half written")
	now = now.Add(reloadEvery + time.Second)
	if !bytes.Equal(second, leaf()) {
		t.Fatal("a broken key replaced the working certificate")
	}
}

// The token goes to the configured node, never on to a redirect target.
func TestClientDoesNotFollowRedirects(t *testing.T) {
	a := withTokens(t)
	leaked := false
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked = true }))
	defer other.Close()
	got := ""
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer node.Close()
	resp, err := a.Client(&http.Transport{}, Admin, time.Second).Get(node.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got != "Bearer "+adminTok || leaked || resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("sent %q, followed %v, status %d", got, leaked, resp.StatusCode)
	}
}
