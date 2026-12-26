// Package valkey opens the connections to Valkey (Redis-compatible): the shared
// cache, cluster state and the shared write-ahead log.
package valkey

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/envvar"
)

const (
	usernameEnv     = "OBSD_REDIS_USERNAME"
	passwordFileEnv = "OBSD_REDIS_PASSWORD_FILE" //nolint:gosec // G101: the name of a variable
	tlsEnv          = "OBSD_REDIS_TLS"
	caEnv           = "OBSD_REDIS_TLS_CA_FILE"
	certEnv         = "OBSD_REDIS_TLS_CERT_FILE"
	keyEnv          = "OBSD_REDIS_TLS_KEY_FILE"
)

// Dialer opens clients with the credentials and TLS settings of the
// environment.
type Dialer struct {
	username, passwordFile string
	tls                    *tls.Config // nil: plain TCP
}

// FromEnv reads and checks the settings. The password and the client
// certificate are read again for every new connection, so they can be rotated
// without a restart.
func FromEnv(log *slog.Logger) (*Dialer, error) {
	env := func(name string) string { return strings.TrimSpace(os.Getenv(name)) }
	d := &Dialer{username: env(usernameEnv), passwordFile: env(passwordFileEnv)}
	if d.username != "" && d.passwordFile == "" {
		return nil, fmt.Errorf("%s needs %s", usernameEnv, passwordFileEnv)
	}
	if d.passwordFile != "" {
		if _, err := d.password(); err != nil {
			return nil, err
		}
	}
	mode, err := envvar.Enum(tlsEnv, "off", "on", "off")
	if err != nil {
		return nil, err
	}
	ca, cert, key := env(caEnv), env(certEnv), env(keyEnv)
	if mode == "off" {
		if ca != "" || cert != "" || key != "" {
			return nil, fmt.Errorf("%s, %s and %s need %s=on", caEnv, certEnv, keyEnv, tlsEnv)
		}
		if d.passwordFile != "" {
			log.Warn("the Valkey password crosses the network in clear text; set " + tlsEnv + "=on")
		}
		return d, nil
	}
	d.tls, err = tlsConfig(ca, cert, key)
	return d, err
}

func tlsConfig(ca, cert, key string) (*tls.Config, error) {
	c := &tls.Config{MinVersion: tls.VersionTLS12}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", caEnv, err)
		}
		c.RootCAs = x509.NewCertPool()
		if !c.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s: no PEM certificate in %s", caEnv, ca)
		}
	}
	if (cert == "") != (key == "") {
		return nil, fmt.Errorf("%s and %s must be set together", certEnv, keyEnv)
	}
	if cert != "" {
		load := func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			pair, err := tls.LoadX509KeyPair(cert, key)
			return &pair, err
		}
		if _, err := load(nil); err != nil {
			return nil, fmt.Errorf("%s, %s: %w", certEnv, keyEnv, err)
		}
		c.GetClientCertificate = load
	}
	return c, nil
}

func (d *Dialer) password() (string, error) {
	b, err := os.ReadFile(d.passwordFile)
	if err != nil {
		return "", fmt.Errorf("%s: %w", passwordFileEnv, err)
	}
	p := strings.TrimSpace(string(b))
	if p == "" {
		return "", errors.New(passwordFileEnv + ": the file is empty")
	}
	return p, nil
}

// Client returns a client for the server at addr. It connects on first use.
func (d *Dialer) Client(addr string) *redis.Client {
	o := &redis.Options{
		Addr: addr, DialTimeout: 2 * time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second,
		TLSConfig: d.tls, // checks the certificate against the host in addr
	}
	if d.passwordFile != "" {
		o.CredentialsProviderContext = func(context.Context) (string, string, error) {
			p, err := d.password()
			return d.username, p, err
		}
	}
	return redis.NewClient(o)
}
