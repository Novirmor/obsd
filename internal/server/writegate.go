package server

import (
	"context"
	"io"
	"net/http"
	"runtime"
	"sync/atomic"

	"google.golang.org/grpc"

	"github.com/novirmor/obsd/internal/envvar"
)

// writeGate keeps one CPU's worth of writes from running while a query does.
// Without it a dozen writers and one query share the CPUs evenly, and the
// query waits. It does nothing while no query runs, nor on a node without the
// query role.
type writeGate struct {
	queries *atomic.Int64 // queries that run now
	slots   chan struct{} // nil: the gate is off
}

// queryPriorityFromEnv reads OBSD_QUERY_PRIORITY.
func queryPriorityFromEnv() (bool, error) {
	v, err := envvar.Enum("OBSD_QUERY_PRIORITY", "off", "on", "off")
	return v == "on", err
}

func newWriteGate(on bool, queries *atomic.Int64) *writeGate {
	g := &writeGate{queries: queries}
	if on {
		g.slots = make(chan struct{}, max(1, runtime.GOMAXPROCS(0)-1))
	}
	return g
}

// enter waits for a slot if a query runs. The caller calls leave when done.
func (g *writeGate) enter(ctx context.Context) (leave func(), err error) {
	if g.slots == nil || g.queries.Load() == 0 {
		return func() {}, nil
	}
	select {
	case g.slots <- struct{}{}:
		return func() { <-g.slots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// handler gates the work of a write from the moment its body has arrived, so
// that a slow client never holds a slot.
func (g *writeGate) handler(h http.Handler) http.Handler {
	if g.slots == nil {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			b := &gatedBody{ReadCloser: r.Body, gate: g, ctx: r.Context()}
			defer b.release()
			r.Body = b
		}
		h.ServeHTTP(w, r)
	})
}

type gatedBody struct {
	io.ReadCloser
	gate  *writeGate
	ctx   context.Context
	leave func() // set once the body has ended
}

func (b *gatedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF && b.leave == nil {
		leave, gateErr := b.gate.enter(b.ctx)
		if gateErr != nil {
			return n, gateErr
		}
		b.leave = leave
	}
	return n, err
}

func (b *gatedBody) release() {
	if b.leave != nil {
		b.leave()
	}
}

// unary gates OTLP over gRPC; the message has arrived when it is called.
func (g *writeGate) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	leave, err := g.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return h(ctx, req)
}
