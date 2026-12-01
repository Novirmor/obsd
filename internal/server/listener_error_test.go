package server_test

import (
	"errors"
	"net"
	"net/http"
	"testing"
)

type failedListener struct{ err error }

func (l failedListener) Accept() (net.Conn, error) { return nil, l.err }
func (l failedListener) Close() error              { return nil }
func (l failedListener) Addr() net.Addr            { return &net.TCPAddr{} }

type temporaryError struct{}

func (temporaryError) Error() string   { return "temporary" }
func (temporaryError) Timeout() bool   { return false }
func (temporaryError) Temporary() bool { return true }

type retryListener struct {
	calls int
	final error
}

func (l *retryListener) Accept() (net.Conn, error) {
	l.calls++
	if l.calls == 1 {
		return nil, temporaryError{}
	}
	return nil, l.final
}
func (*retryListener) Close() error   { return nil }
func (*retryListener) Addr() net.Addr { return &net.TCPAddr{} }

// Run uses http.Server.Serve through ListenAndServe for OTLP/HTTP; a
// non-temporary accept error must be returned to its errgroup.
func TestOTLPHTTPPermanentAcceptError(t *testing.T) {
	want := errors.New("injected permanent accept failure")
	srv := &http.Server{Handler: http.NewServeMux()}
	if err := srv.Serve(failedListener{err: want}); !errors.Is(err, want) {
		t.Fatalf("Serve error = %v, want %v", err, want)
	}
}

func TestOTLPHTTPTemporaryAcceptErrorRetries(t *testing.T) {
	want := errors.New("permanent after retry")
	listener := &retryListener{final: want}
	srv := &http.Server{Handler: http.NewServeMux()}
	if err := srv.Serve(listener); !errors.Is(err, want) || listener.calls != 2 {
		t.Fatalf("Serve error=%v calls=%d", err, listener.calls)
	}
}
