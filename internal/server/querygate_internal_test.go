package server

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/config"
)

func testGate(n int, timeout time.Duration) *Server {
	return &Server{
		cfg:        &config.Config{Query: config.QueryConfig{MaxConcurrent: n, Timeout: timeout}},
		querySlots: make(chan struct{}, n),
	}
}

// An abandoned query (client gone or deadline) reaches the handler through
// the context, releases its slot and is counted (W4.3, the Explore case).
func TestQueryGateCancelsAndCounts(t *testing.T) {
	s := testGate(1, 30*time.Millisecond)
	var started atomic.Bool
	done := make(chan error, 1)
	wrap := s.queryGate(func(h http.Handler) http.Handler { return h })
	h := wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started.Store(true)
		<-r.Context().Done() // a long engine query watching its context
		done <- r.Context().Err()
	}))
	rec := httptest.NewRecorder()
	go h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/query", nil))
	for !started.Load() {
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("handler context was not cancelled")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the deadline did not reach the handler")
	}
	for s.queryActive.Load() != 0 || len(s.querySlots) != 0 {
		time.Sleep(time.Millisecond)
	}
	if s.queryCancelled.Load() == 0 {
		t.Fatal("the cancellation was not counted")
	}
}

// A request that waits out the deadline in the queue is refused with 503
// and counted, without touching the handler.
func TestQueryGateRefusesQueuedTimeout(t *testing.T) {
	s := testGate(1, 30*time.Millisecond)
	s.querySlots <- struct{}{} // the only slot is busy
	var ran atomic.Bool
	wrap := s.queryGate(func(h http.Handler) http.Handler { return h })
	h := wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ran.Store(true) }))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/query", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if ran.Load() {
		t.Fatal("the handler ran without a slot")
	}
	if s.queryCancelled.Load() != 1 {
		t.Fatalf("cancelled = %d, want 1", s.queryCancelled.Load())
	}
	<-s.querySlots
}
