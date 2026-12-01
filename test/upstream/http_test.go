// Package upstream tests the public HTTP APIs with independent upstream fixtures.
package upstream_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/novirmor/obsd/internal/server"
	"github.com/novirmor/obsd/internal/testutil"
)

// backend is the in-process Go server.
func backend(t *testing.T) http.Handler {
	t.Helper()
	s, err := server.New(t.Context(), testutil.Config(t), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Store.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return s.Handler()
}

func request(t *testing.T, h http.Handler, method, path, contentType string, body []byte, wantStatus int) []byte {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != wantStatus {
		t.Fatalf("%s %s: got %d, want %d: %s", method, path, w.Code, wantStatus, w.Body.String())
	}
	return w.Body.Bytes()
}

func decode[T any](t *testing.T, b []byte) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatalf("decode JSON: %v: %.300s", err, b)
	}
	return v
}

func fixture(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func hotAndLake(t *testing.T, h http.Handler, check func(*testing.T)) {
	t.Helper()
	t.Run("hot", check)
	request(t, h, "POST", "/api/v1/admin/flush", "", nil, 204)
	t.Run("lake", check)
}
