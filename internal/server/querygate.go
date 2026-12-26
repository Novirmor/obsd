package server

import (
	"context"
	"fmt"
	"net/http"
)

// queryGate bounds concurrent read queries and applies the query deadline
// to every query API (Prometheus, Loki, Jaeger), not only PromQL: the
// shared DuckDB is one engine in one process. Requests queue for a slot;
// a client that goes away while waiting is refused, and cancellation —
// client disconnect or deadline — reaches the engine through the request
// context (the DuckDB driver interrupts the running query).
func (s *Server) queryGate(next func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return next(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			if s.cfg.Query.Timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, s.cfg.Query.Timeout)
				defer cancel()
			}
			release, err := s.querySlot(ctx)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			defer release()
			h.ServeHTTP(w, r.WithContext(ctx))
			if ctx.Err() != nil {
				s.queryCancelled.Add(1)
			}
		}))
	}
}

// querySlot waits for a query slot and returns its release.
func (s *Server) querySlot(ctx context.Context) (func(), error) {
	if s.cfg.Query.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.Query.Timeout)
		defer cancel()
	}
	select {
	case s.querySlots <- struct{}{}:
	case <-ctx.Done():
		s.queryCancelled.Add(1)
		return nil, fmt.Errorf("query timed out waiting for a query slot: %w", ctx.Err())
	}
	s.queryActive.Add(1)
	return func() {
		s.queryActive.Add(-1)
		<-s.querySlots
	}, nil
}
