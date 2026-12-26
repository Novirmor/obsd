package valkey

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func write(t *testing.T, name string, b []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// certificate returns the files of a self-signed certificate for 127.0.0.1,
// which is its own CA.
func certificate(t *testing.T) (cert, key string) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	c := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, c, c, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	return write(t, "tls.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		write(t, "tls.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: kb}))
}

func TestPasswordAndTLS(t *testing.T) {
	cert, key := certificate(t)
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	pem, _ := os.ReadFile(cert)
	roots.AppendCertsFromPEM(pem)
	// As Valkey does by default, ask for a client certificate.
	srv, err := miniredis.RunTLS(&tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	srv.RequireUserAuth("obsd", "first")
	password := write(t, "password", []byte("first\n"))
	t.Setenv(usernameEnv, "obsd")
	t.Setenv(passwordFileEnv, password)
	t.Setenv(tlsEnv, "on")
	t.Setenv(certEnv, cert)
	t.Setenv(keyEnv, key)
	ping := func() error {
		t.Helper()
		d, err := FromEnv(slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		c := d.Client(srv.Addr())
		defer func() { _ = c.Close() }()
		return c.Ping(t.Context()).Err()
	}
	if err := ping(); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("an unknown CA was accepted: %v", err)
	}
	t.Setenv(caEnv, cert)
	if err := ping(); err != nil {
		t.Fatal(err)
	}

	// A new password is used without a restart.
	d, err := FromEnv(slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	srv.RequireUserAuth("obsd", "second")
	if err := os.WriteFile(password, []byte("second"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := d.Client(srv.Addr())
	defer func() { _ = c.Close() }()
	if err := c.Ping(t.Context()).Err(); err != nil {
		t.Fatalf("after the password changed: %v", err)
	}
}

func TestSettingsAreChecked(t *testing.T) {
	good := write(t, "p", []byte("x"))
	for name, c := range map[string]struct {
		env  map[string]string
		want string
	}{
		"user alone":    {map[string]string{usernameEnv: "u"}, passwordFileEnv},
		"missing file":  {map[string]string{passwordFileEnv: "/nonexistent"}, passwordFileEnv},
		"empty file":    {map[string]string{passwordFileEnv: write(t, "e", []byte("\n"))}, "empty"},
		"bad switch":    {map[string]string{tlsEnv: "maybe"}, tlsEnv},
		"CA, TLS off":   {map[string]string{caEnv: good}, tlsEnv + "=on"},
		"CA not PEM":    {map[string]string{tlsEnv: "on", caEnv: good}, "no PEM"},
		"cert, no key":  {map[string]string{tlsEnv: "on", certEnv: good}, "together"},
		"nothing is ok": {nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			_, err := FromEnv(slog.New(slog.DiscardHandler))
			if (c.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.want)) {
				t.Errorf("got %v, want %q", err, c.want)
			}
		})
	}
}
