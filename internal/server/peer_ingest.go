package server

import (
	"errors"
	"io"
	"net/http"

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
	case errors.Is(err, store.ErrBacklog):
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
	res, err := s.Ingest.WriteSeriesLocal(payload.Tenant, payload.Series, payload.Meta, len(raw))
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
	if err := writeFn(b, len(b.Rows[tb])); err != nil {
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
