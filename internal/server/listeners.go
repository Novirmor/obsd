package server

import (
	"context"
	"net/http"
	"runtime/debug"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/novirmor/obsd/internal/ingest"
)

// otlpGRPC builds the OTLP gRPC receiver. The recoverer comes first, so it
// also covers the interceptors after it.
func (s *Server) otlpGRPC(otlp *ingest.OTLP) *grpc.Server {
	opts := slices.Concat(
		[]grpc.ServerOption{grpc.ChainUnaryInterceptor(s.grpcRecoverer)},
		s.access.GRPCOptions(),
		[]grpc.ServerOption{grpc.ChainUnaryInterceptor(s.writes.unary), grpc.MaxRecvMsgSize(int(s.cfg.Ingest.MaxRequestBytes))},
	)
	gs := grpc.NewServer(opts...)
	otlp.RegisterGRPC(gs)
	return gs
}

// stopServers ends live tails and lets running HTTP requests finish until ctx
// ends.
func (s *Server) stopServers(ctx context.Context, servers []*http.Server) {
	s.StopTails() // Shutdown does not know these connections
	for _, srv := range servers {
		if err := srv.Shutdown(ctx); err != nil {
			s.log.Warn("requests cut off at shutdown", "addr", srv.Addr, "err", err)
		}
	}
}

// grpcRecoverer answers a panicking request with an error, as recoverer does
// for HTTP. gRPC does not recover by itself: one bad request would end the
// process.
func (s *Server) grpcRecoverer(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if v := recover(); v != nil {
			s.log.Error("panic in handler", "method", info.FullMethod, "panic", v, "stack", string(debug.Stack()))
			resp, err = nil, status.Error(codes.Internal, "internal server error")
		}
	}()
	return h(ctx, req)
}

// StopTails ends the live tail connections, as a shutdown does.
func (s *Server) StopTails() { s.tails.Close() }
