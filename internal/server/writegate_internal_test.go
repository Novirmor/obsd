package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
)

func oneSlotGate(queries *atomic.Int64) *writeGate {
	return &writeGate{queries: queries, slots: make(chan struct{}, 1)}
}

func TestWriteGate(t *testing.T) {
	var queries, running, most atomic.Int64
	g := oneSlotGate(&queries)
	work := make(chan struct{})
	entered := make(chan struct{}, 8)
	h := g.handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if _, err := io.ReadAll(r.Body); err != nil {
			return
		}
		most.Store(max(most.Load(), running.Add(1)))
		entered <- struct{}{}
		<-work
		running.Add(-1)
	}))
	send := func(ctx context.Context, body io.Reader) chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", body).WithContext(ctx))
		}()
		return done
	}
	quiet := func() bool {
		select {
		case <-entered:
			return false
		case <-time.After(50 * time.Millisecond):
			return true
		}
	}
	bg := t.Context()

	// No query: writes run side by side.
	a, b := send(bg, strings.NewReader("x")), send(bg, strings.NewReader("x"))
	<-entered
	<-entered
	work <- struct{}{}
	work <- struct{}{}
	<-a
	<-b

	// A query runs. A client that has not sent its body holds no slot.
	queries.Store(1)
	slow, stop := io.Pipe()
	slowDone := send(bg, slow)
	a = send(bg, strings.NewReader("x"))
	<-entered
	ctx, cancel := context.WithCancel(bg)
	b = send(ctx, strings.NewReader("x"))
	if !quiet() {
		t.Fatal("two writes ran next to a query")
	}
	cancel() // a client that goes away stops waiting
	<-b
	work <- struct{}{}
	<-a
	stop.Close()
	<-entered // the slot was given back
	work <- struct{}{}
	<-slowDone
	if len(g.slots) != 0 {
		t.Fatal("a slot was not given back")
	}
}

func TestWriteGateGRPC(t *testing.T) {
	var queries atomic.Int64
	queries.Store(1)
	g := oneSlotGate(&queries)
	inside := func(context.Context, any) (any, error) { return len(g.slots), nil }
	if n, err := g.unary(t.Context(), nil, &grpc.UnaryServerInfo{}, inside); err != nil || n != 1 {
		t.Fatalf("slots taken inside: %v, %v", n, err)
	}
	g.slots <- struct{}{}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := g.unary(ctx, nil, &grpc.UnaryServerInfo{}, inside); err == nil {
		t.Fatal("ran without a slot")
	}
}

// Every way to send data over HTTP reads its body to the end, which is where
// the gate takes hold.
func TestWritesPassTheGate(t *testing.T) {
	s := backupServer(t)
	s.writes = oneSlotGate(&s.queryActive)
	s.queryActive.Store(1)
	s.writes.slots <- struct{}{} // taken: a gated write waits
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, path := range []string{"/api/v1/write", "/loki/api/v1/push", "/otlp/v1/metrics", "/otlp/v1/logs", "/otlp/v1/traces", "/api/v1/otlp/v1/metrics"} {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}")).WithContext(ctx)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if !strings.Contains(w.Body.String(), context.Canceled.Error()) {
			t.Errorf("%s did not wait at the gate: %d %s", path, w.Code, w.Body)
		}
	}
}
