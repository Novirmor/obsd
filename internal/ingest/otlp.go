package ingest

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/tenant"
)

// OTLP exposes OTLP/gRPC and OTLP/HTTP receivers for all signals.
type OTLP struct {
	Svc     *Service
	Tenants *tenant.Resolver
}

func grpcErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrLimited):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, ErrBadRequest), errors.Is(err, tenant.ErrInvalid), errors.Is(err, store.ErrRequestTooLarge), errors.Is(err, store.ErrInvalidUTF8):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, tenant.ErrMissing):
		return status.Error(codes.Unauthenticated, err.Error())
	}
	return status.Error(codes.Unavailable, err.Error())
}

// RegisterGRPC registers the three OTLP services.
func (o *OTLP) RegisterGRPC(s *grpc.Server) {
	pmetricotlp.RegisterGRPCServer(s, &grpcMetrics{o: o})
	plogotlp.RegisterGRPCServer(s, &grpcLogs{o: o})
	ptraceotlp.RegisterGRPCServer(s, &grpcTraces{o: o})
}

type grpcMetrics struct {
	pmetricotlp.UnimplementedGRPCServer
	o *OTLP
}

func (g *grpcMetrics) Export(ctx context.Context, req pmetricotlp.ExportRequest) (pmetricotlp.ExportResponse, error) {
	resp := pmetricotlp.NewExportResponse()
	t, err := g.o.Tenants.FromGRPC(ctx)
	if err != nil {
		return resp, grpcErr(err)
	}
	rej, err := g.o.Svc.OTLPMetrics(ctx, t, req.Metrics(), 0)
	if rej > 0 {
		resp.PartialSuccess().SetRejectedDataPoints(int64(rej))
		resp.PartialSuccess().SetErrorMessage("some data points were rejected (delta temporality or limits)")
	}
	return resp, grpcErr(err)
}

type grpcLogs struct {
	plogotlp.UnimplementedGRPCServer
	o *OTLP
}

func (g *grpcLogs) Export(ctx context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	resp := plogotlp.NewExportResponse()
	t, err := g.o.Tenants.FromGRPC(ctx)
	if err != nil {
		return resp, grpcErr(err)
	}
	_, err = g.o.Svc.OTLPLogs(ctx, t, req.Logs(), 0)
	return resp, grpcErr(err)
}

type grpcTraces struct {
	ptraceotlp.UnimplementedGRPCServer
	o *OTLP
}

func (g *grpcTraces) Export(ctx context.Context, req ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	resp := ptraceotlp.NewExportResponse()
	t, err := g.o.Tenants.FromGRPC(ctx)
	if err != nil {
		return resp, grpcErr(err)
	}
	_, err = g.o.Svc.OTLPTraces(ctx, t, req.Traces(), 0)
	return resp, grpcErr(err)
}

// HTTPHandler serves /v1/metrics, /v1/logs and /v1/traces.
func (o *OTLP) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/metrics", o.handle(func(ctx context.Context, t string, body []byte, json bool) (int, func(bool) ([]byte, error), error) {
		req := pmetricotlp.NewExportRequest()
		if err := unmarshal(req.UnmarshalJSON, req.UnmarshalProto, body, json); err != nil {
			return 0, nil, err
		}
		rej, err := o.Svc.OTLPMetrics(ctx, t, req.Metrics(), len(body))
		resp := pmetricotlp.NewExportResponse()
		if rej > 0 {
			resp.PartialSuccess().SetRejectedDataPoints(int64(rej))
			resp.PartialSuccess().SetErrorMessage("some data points were rejected (delta temporality or limits)")
		}
		return rej, marshaller(resp.MarshalJSON, resp.MarshalProto), err
	}))
	mux.HandleFunc("POST /v1/logs", o.handle(func(ctx context.Context, t string, body []byte, json bool) (int, func(bool) ([]byte, error), error) {
		req := plogotlp.NewExportRequest()
		if err := unmarshal(req.UnmarshalJSON, req.UnmarshalProto, body, json); err != nil {
			return 0, nil, err
		}
		_, err := o.Svc.OTLPLogs(ctx, t, req.Logs(), len(body))
		resp := plogotlp.NewExportResponse()
		return 0, marshaller(resp.MarshalJSON, resp.MarshalProto), err
	}))
	mux.HandleFunc("POST /v1/traces", o.handle(func(ctx context.Context, t string, body []byte, json bool) (int, func(bool) ([]byte, error), error) {
		req := ptraceotlp.NewExportRequest()
		if err := unmarshal(req.UnmarshalJSON, req.UnmarshalProto, body, json); err != nil {
			return 0, nil, err
		}
		_, err := o.Svc.OTLPTraces(ctx, t, req.Traces(), len(body))
		resp := ptraceotlp.NewExportResponse()
		return 0, marshaller(resp.MarshalJSON, resp.MarshalProto), err
	}))
	return mux
}

func unmarshal(j, p func([]byte) error, body []byte, isJSON bool) error {
	var err error
	if isJSON {
		err = j(body)
	} else {
		err = p(body)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	return nil
}

func marshaller(j, p func() ([]byte, error)) func(bool) ([]byte, error) {
	return func(isJSON bool) ([]byte, error) {
		if isJSON {
			return j()
		}
		return p()
	}
}

type otlpFn func(ctx context.Context, tenant string, body []byte, json bool) (int, func(bool) ([]byte, error), error)

func (o *OTLP) handle(fn otlpFn) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		t, err := o.Tenants.FromHTTP(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		ct := r.Header.Get("Content-Type")
		isJSON := strings.HasPrefix(ct, "application/json")
		if !isJSON && !strings.HasPrefix(ct, "application/x-protobuf") && ct != "" {
			http.Error(w, "unsupported content type "+ct, http.StatusUnsupportedMediaType)
			return
		}
		var rd io.Reader = http.MaxBytesReader(w, r.Body, o.Svc.MaxBody)
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(rd)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			defer func() { _ = gz.Close() }()
			rd = &capReader{r: gz, n: o.Svc.MaxBody * MaxDecodedFactor}
		}
		body, err := io.ReadAll(rd)
		if err != nil {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		_, enc, err := fn(r.Context(), t, body, isJSON)
		if err != nil {
			code := http.StatusServiceUnavailable
			switch {
			case errors.Is(err, ErrBadRequest), errors.Is(err, store.ErrInvalidUTF8):
				code = http.StatusBadRequest
			case errors.Is(err, ErrLimited):
				code = http.StatusTooManyRequests
				w.Header().Set("Retry-After", "1")
			case errors.Is(err, store.ErrRequestTooLarge):
				code = http.StatusRequestEntityTooLarge
			case errors.Is(err, store.ErrBacklog), errors.Is(err, store.ErrDiskLow):
				w.Header().Set("Retry-After", BacklogRetryAfter)
			case errors.Is(err, ErrPeerUncertain):
				w.Header().Set("Retry-After", "1")
			}
			http.Error(w, err.Error(), code)
			return
		}
		out, err := enc(isJSON)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if isJSON {
			w.Header().Set("Content-Type", "application/json")
		} else {
			w.Header().Set("Content-Type", "application/x-protobuf")
		}
		w.Write(out) // nosemgrep: no-direct-write-to-responsewriter -- protobuf or JSON, never HTML
	}
}
