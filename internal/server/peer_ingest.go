package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/store"
)

func (s *Server) readPeerBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.Header.Get(ingest.PeerForwardHeader) != "1" {
		http.Error(w, "missing peer forward header", http.StatusBadRequest)
		return nil, false
	}
	if s.Store.IsDraining() {
		http.Error(w, "ingester draining", http.StatusServiceUnavailable)
		return nil, false
	}
	maxBytes := s.Ingest.MaxBody
	if maxBytes <= 0 {
		maxBytes = 32 << 20
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil, false
	}
	if int64(len(raw)) > maxBytes {
		http.Error(w, "peer payload too large", http.StatusRequestEntityTooLarge)
		return nil, false
	}
	return raw, true
}

// claimPeerWrite claims a forwarded sub-batch before this peer writes it
// (store.ClaimForward). It returns finish, to call with the write's outcome,
// and false when the request is already answered: the origin took the
// sub-batch over after a timeout (409), or the claim could not be made (503,
// the origin then claims it and writes it itself).
func (s *Server) claimPeerWrite(w http.ResponseWriter, r *http.Request) (finish func(written bool), ok bool) {
	id := r.Header.Get(ingest.PeerForwardIDHeader)
	if id == "" {
		return func(bool) {}, true
	}
	won, cur, err := s.Store.ClaimForward(r.Context(), id, store.ForwardPeer)
	switch {
	case errors.Is(err, store.ErrNoForwardClaims):
		return func(bool) {}, true
	case err != nil:
		http.Error(w, "peer forward claim: "+err.Error(), http.StatusServiceUnavailable)
		return nil, false
	case !won:
		http.Error(w, "peer forward already claimed ("+cur+")", http.StatusConflict)
		return nil, false
	}
	return func(written bool) {
		// The origin may have given up on this request: its context is
		// gone, but the outcome must still be recorded for its fallback.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := s.Store.FinishForward(ctx, id, written); err != nil {
			s.log.Warn("peer forward claim not updated", "id", id, "written", written, "err", err)
		}
	}, true
}

func writePeerIngestError(w http.ResponseWriter, err error) {
	code := http.StatusServiceUnavailable
	switch {
	case errors.Is(err, ingest.ErrBadRequest), errors.Is(err, store.ErrInvalidUTF8):
		code = http.StatusBadRequest
	case errors.Is(err, ingest.ErrDecodedTooLarge), errors.Is(err, store.ErrRequestTooLarge):
		code = http.StatusRequestEntityTooLarge
	case errors.Is(err, ingest.ErrLimited):
		code = http.StatusTooManyRequests
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, store.ErrBacklog), errors.Is(err, store.ErrDiskLow):
		w.Header().Set("Retry-After", ingest.BacklogRetryAfter)
	}
	http.Error(w, err.Error(), code)
}

func (s *Server) servePeerMetrics(w http.ResponseWriter, r *http.Request) {
	raw, ok := s.readPeerBody(w, r)
	if !ok {
		return
	}
	payload, err := ingest.DecodePeerMetrics(raw, s.Ingest.MaxBody)
	if err != nil {
		code := http.StatusBadRequest
		if errors.Is(err, ingest.ErrDecodedTooLarge) {
			code = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), code)
		return
	}
	finish, ok := s.claimPeerWrite(w, r)
	if !ok {
		return
	}
	res, err := s.Ingest.WriteSeriesLocal(payload.Tenant, payload.Series, payload.Meta, len(raw))
	finish(err == nil)
	if err != nil {
		writePeerIngestError(w, err)
		return
	}
	apiutil.WriteJSON(w, http.StatusOK, res)
}

func (s *Server) servePeerBatch(w http.ResponseWriter, r *http.Request, signal string, writeFn func(*store.Batch, int) error) {
	raw, ok := s.readPeerBody(w, r)
	if !ok {
		return
	}
	b, err := store.DecodeBatchWire(raw, signal)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	tb := store.Logs
	if signal == store.SignalTraces {
		tb = store.Spans
	}
	finish, ok := s.claimPeerWrite(w, r)
	if !ok {
		return
	}
	err = writeFn(b, len(b.Rows[tb]))
	finish(err == nil)
	if err != nil {
		writePeerIngestError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) servePeerLogs(w http.ResponseWriter, r *http.Request) {
	s.servePeerBatch(w, r, store.SignalLogs, s.Ingest.WriteLogsLocal)
}

func (s *Server) servePeerTraces(w http.ResponseWriter, r *http.Request) {
	s.servePeerBatch(w, r, store.SignalTraces, s.Ingest.WriteTracesLocal)
}
