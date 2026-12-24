package e2e

import (
	"crypto/tls"
	"crypto/x509"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// The --secure variants run the same tests against a stack with TLS and
// tokens. Every client here uses the default transport, so it is the one
// place that trusts the stack's certificate and adds the token a path needs.
func init() {
	dir := os.Getenv("OBS_E2E_SECURE_DIR")
	if dir == "" {
		return
	}
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			log.Fatal(err)
		}
		return strings.TrimSpace(string(b))
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(read("tls.crt"))) {
		log.Fatal("no certificate in ", dir)
	}
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.TLSClientConfig = &tls.Config{RootCAs: roots}
	http.DefaultTransport = secureTransport{base, read("read"), read("write"), read("admin")}
}

type secureTransport struct {
	base               *http.Transport
	read, write, admin string
}

func (t secureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" { // the tests' own proxy
		return t.base.RoundTrip(r)
	}
	token := t.read
	switch p := r.URL.Path; {
	case strings.HasPrefix(p, "/api/v1/admin/"), strings.HasPrefix(p, "/internal/"), p == "/api/v1/status/lake":
		token = t.admin
	case p == "/api/v1/write", p == "/loki/api/v1/push", strings.HasPrefix(p, "/otlp/"):
		token = t.write
	}
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+token)
	return t.base.RoundTrip(r)
}
