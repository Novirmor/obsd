package access

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/novirmor/obsd/internal/config"
)

const (
	certEnv = "OBSD_TLS_CERT_FILE"
	keyEnv  = "OBSD_TLS_KEY_FILE"
	caEnv   = "OBSD_TLS_CA_FILE"
)

// Access is a node's security settings. Everything is off when no variable
// is set.
type Access struct {
	cert   *watched[*tls.Certificate] // nil: plain HTTP and gRPC
	roots  *x509.CertPool             // nil: the system's
	tokens *tokens                    // nil: no token is asked for
}

// FromEnv reads and checks the TLS and token file settings.
func FromEnv(cfg *config.Config, log *slog.Logger) (*Access, error) {
	a := &Access{}
	env := func(name string) string { return strings.TrimSpace(os.Getenv(name)) }
	certFile, keyFile := env(certEnv), env(keyEnv)
	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("%s and %s must be set together", certEnv, keyEnv)
	}
	var err error
	if certFile != "" {
		a.cert, err = watch(log, func(c [][]byte) (*tls.Certificate, error) {
			pair, err := tls.X509KeyPair(c[0], c[1])
			return &pair, err
		}, certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("%s, %s: %w", certEnv, keyEnv, err)
		}
	}
	if ca := env(caEnv); ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", caEnv, err)
		}
		if a.roots, err = x509.SystemCertPool(); err != nil {
			a.roots = x509.NewCertPool()
		}
		if !a.roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s: no PEM certificate in %s", caEnv, ca)
		}
	}
	header := cfg.Auth.TenantHeader
	if header == "" {
		header = "X-Scope-OrgID"
	}
	if a.tokens, err = tokensFromEnv(header, os.Getenv, log); err != nil {
		return nil, err
	}
	if a.tokens != nil && a.cert == nil {
		log.Warn("bearer tokens are on without TLS: they cross the network in clear text unless a proxy adds TLS")
	}
	return a, nil
}

// TLS reports whether the listeners speak TLS.
func (a *Access) TLS() bool { return a.cert != nil }

func (a *Access) serverTLS() *tls.Config {
	return &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return a.cert.get(), nil },
	}
}

// ListenAndServe runs srv, with TLS when it is on, until it is shut down.
func (a *Access) ListenAndServe(srv *http.Server) error {
	var err error
	if a.TLS() {
		srv.TLSConfig = a.serverTLS()
		err = srv.ListenAndServeTLS("", "")
	} else {
		err = srv.ListenAndServe()
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// GRPCOptions secures the OTLP gRPC server.
func (a *Access) GRPCOptions() []grpc.ServerOption {
	var opts []grpc.ServerOption
	if a.TLS() {
		opts = append(opts, grpc.Creds(credentials.NewTLS(a.serverTLS())))
	}
	if a.tokens != nil {
		opts = append(opts, grpc.UnaryInterceptor(a.tokens.unary), grpc.StreamInterceptor(a.tokens.stream))
	}
	return opts
}

// Guard asks for the token a request's class needs. Without tokens it is
// next itself.
func (a *Access) Guard(classify func(*http.Request) Class, next http.Handler) http.Handler {
	if a.tokens == nil {
		return next
	}
	return a.tokens.http(classify, next)
}

// Classifier derives a request's class from where its route is registered:
// admin and write hold copies of those routes. Whatever is in neither is Read.
func Classifier(admin, write *http.ServeMux) func(*http.Request) Class {
	return func(r *http.Request) Class {
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			switch r.URL.Path {
			case "/ready", "/-/ready", "/-/healthy":
				return Public
			case "/metrics":
				return Metrics
			}
		}
		if _, pattern := admin.Handler(r); pattern != "" {
			return Admin
		}
		if _, pattern := write.Handler(r); pattern != "" {
			return Write
		}
		return Read
	}
}

// Always classifies every request of a listener as c.
func Always(c Class) func(*http.Request) Class { return func(*http.Request) Class { return c } }

// Client returns the HTTP client for requests of class c to other obsd
// nodes. It trusts OBSD_TLS_CA_FILE and sends the first token of this node's
// own file of that class. It follows no redirect: the token is for the
// configured node only.
func (a *Access) Client(base *http.Transport, c Class, timeout time.Duration) *http.Client {
	if a.roots != nil {
		base.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: a.roots}
	}
	client := &http.Client{Timeout: timeout, Transport: base}
	if a.tokens != nil {
		client.Transport = &tokenTransport{base: base, tokens: a.tokens, class: c}
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	return client
}

type tokenTransport struct {
	base   *http.Transport
	tokens *tokens
	class  Class
}

func (t *tokenTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if token := t.tokens.set(t.class).first; token != "" {
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return t.base.RoundTrip(r)
}

// CloseIdleConnections lets http.Client close the wrapped transport's
// connections.
func (t *tokenTransport) CloseIdleConnections() { t.base.CloseIdleConnections() }
