package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// Small hot reads keep the buffered contract (X-Obsd-Rows included); past
// 64 KiB the response streams and the row-count header is absent (never
// "0", so the querier still reads the stream).
func TestHotWriterStreamsLargeResponses(t *testing.T) {
	chunk := make([]byte, 32<<10)
	for i := range chunk {
		chunk[i] = byte(i)
	}

	small := httptest.NewRecorder()
	h := &hotWriter{w: small}
	if _, err := h.Write(chunk); err != nil {
		t.Fatal(err)
	}
	if h.flushed {
		t.Fatal("a small response must stay buffered")
	}
	if err := h.finish(7); err != nil {
		t.Fatal(err)
	}
	if small.Code != http.StatusOK || small.Body.Len() != len(chunk) {
		t.Fatalf("code %d body %d", small.Code, small.Body.Len())
	}
	if got := small.Header().Get("X-Obsd-Rows"); got != "7" {
		t.Fatalf("X-Obsd-Rows = %q, want 7", got)
	}
	if got := small.Header().Get("Content-Type"); got != "application/vnd.apache.arrow.stream" {
		t.Fatalf("Content-Type = %q", got)
	}

	large := httptest.NewRecorder()
	h = &hotWriter{w: large}
	for i := 0; i < 5; i++ {
		if _, err := h.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if !h.flushed {
		t.Fatal("a response past 64 KiB must stream")
	}
	if large.Body.Len() != 5*len(chunk) {
		t.Fatalf("streamed %d bytes, want %d", large.Body.Len(), 5*len(chunk))
	}
	if got := large.Header().Get("X-Obsd-Rows"); got != "" {
		t.Fatalf("streamed response carries X-Obsd-Rows %q", got)
	}
	if err := h.finish(1); err != nil {
		t.Fatal(err)
	}
	if large.Body.Len() != 5*len(chunk) {
		t.Fatal("finish after streaming must not add bytes")
	}
}
