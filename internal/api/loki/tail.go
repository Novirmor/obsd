package loki

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/tenant"
)

// Live tail: Grafana's Live button. A connection reads the new lines once a
// second, as a query of its own, so between two reads it holds nothing but the
// connection.

const (
	tailInterval    = time.Second
	tailMaxDuration = time.Hour // as in Loki; the client connects again
	tailWriteWait   = 10 * time.Second
	tailMaxDelay    = 5 * time.Second
)

// Tails are the open live tail connections of this process.
type Tails struct {
	max  int
	slot func(context.Context) (func(), error) // a query slot and its release
	ctx  context.Context
	stop context.CancelFunc
	open atomic.Int64

	mu sync.Mutex // orders wg.Add before Close
	wg sync.WaitGroup
}

// NewTails allows limit connections. slot limits the queries behind them.
func NewTails(limit int, slot func(context.Context) (func(), error)) *Tails {
	t := &Tails{max: limit, slot: slot}
	t.ctx, t.stop = context.WithCancel(context.Background())
	return t
}

// Open returns the number of connections.
func (t *Tails) Open() int64 { return t.open.Load() }

// Close ends all connections and waits for their last query. The HTTP server
// does not do this: it no longer knows a connection that became a WebSocket.
func (t *Tails) Close() {
	t.mu.Lock()
	t.stop()
	t.mu.Unlock()
	t.wg.Wait()
}

func (t *Tails) add() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		return errors.New("obsd is shutting down")
	}
	if t.open.Load() >= int64(t.max) {
		return fmt.Errorf("too many live tail connections, the limit is %d (OBSD_TAIL_MAX_CONNECTIONS)", t.max)
	}
	t.open.Add(1)
	t.wg.Add(1)
	return nil
}

func (t *Tails) done() {
	t.open.Add(-1)
	t.wg.Done()
}

// RegisterTail serves live tail. wrap must not hold a query slot.
func (a *API) RegisterTail(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	mux.Handle("GET /loki/api/v1/tail", wrap(http.HandlerFunc(a.tail)))
}

type tailMessage struct {
	Streams []stream      `json:"streams"`
	Dropped []tailDropped `json:"dropped_entries,omitempty"`
}

type tailDropped struct {
	Labels    map[string]string `json:"labels"`
	Timestamp string            `json:"timestamp"`
}

func (a *API) tail(w http.ResponseWriter, r *http.Request) {
	if err := apiutil.Form(r); err != nil {
		badRequest(w, err)
		return
	}
	if !websocket.IsWebSocketUpgrade(r) {
		badRequest(w, errors.New("live tail needs a WebSocket connection"))
		return
	}
	start, err := timeParam(r, "start", time.Now().Add(-time.Hour))
	if err != nil {
		badRequest(w, err)
		return
	}
	delay := time.Duration(apiutil.IntParam(r, "delay_for", 0)) * time.Second
	if delay < 0 || delay > tailMaxDelay {
		badRequest(w, fmt.Errorf("delay_for can't be greater than %.0f", tailMaxDelay.Seconds()))
		return
	}
	lt, err := a.Engine.NewTail(tenant.From(r.Context()), r.FormValue("query"), start, apiutil.IntParam(r, "limit", 100))
	if err != nil {
		fail(w, err)
		return
	}
	if err := a.Tails.add(); err != nil {
		apiutil.WriteJSON(w, http.StatusTooManyRequests, resp{Status: "error", ErrorType: "too_many_requests", Error: err.Error()})
		return
	}
	defer a.Tails.done()
	// Without a CheckOrigin the upgrader refuses a browser page of another
	// origin; TestLiveTailRefuses checks that.
	var up websocket.Upgrader
	c, err := up.Upgrade(w, r, nil) // nosemgrep: websocket-missing-origin-check -- the default check is strict
	if err != nil {
		return // Upgrade has answered
	}
	defer func() { _ = c.Close() }()
	code, reason := a.Tails.follow(c, lt, delay)
	_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason[:min(len(reason), 120)]), time.Now().Add(time.Second))
}

// follow sends lines until the client leaves, and returns the close message.
func (t *Tails) follow(c *websocket.Conn, lt *logql.Tail, delay time.Duration) (int, string) {
	ctx, cancel := context.WithTimeout(t.ctx, tailMaxDuration)
	defer cancel()
	// A WebSocket shows that the client left only to a reader.
	c.SetReadLimit(4 << 10)
	go func() {
		defer cancel()
		for {
			if _, _, err := c.NextReader(); err != nil {
				return
			}
		}
	}()
	tick := time.NewTicker(tailInterval)
	defer tick.Stop()
	for {
		b, err := t.poll(ctx, lt, time.Now().Add(-delay))
		if ctx.Err() != nil {
			return websocket.CloseGoingAway, "live tail ended"
		}
		if err != nil {
			return websocket.CloseInternalServerErr, err.Error()
		}
		if err := send(c, b); err != nil {
			return websocket.CloseAbnormalClosure, ""
		}
		if b.More {
			continue
		}
		select {
		case <-ctx.Done():
			return websocket.CloseGoingAway, "live tail ended"
		case <-tick.C:
		}
	}
}

func (t *Tails) poll(ctx context.Context, lt *logql.Tail, now time.Time) (*logql.TailBatch, error) {
	release, err := t.slot(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return lt.Poll(ctx, now)
}

// send writes the lines, or a ping: it finds a client that went away silently.
func send(c *websocket.Conn, b *logql.TailBatch) error {
	deadline := time.Now().Add(tailWriteWait)
	if len(b.Streams) == 0 && b.Skipped.IsZero() {
		return c.WriteControl(websocket.PingMessage, nil, deadline)
	}
	m := tailMessage{Streams: make([]stream, len(b.Streams))}
	for i, s := range b.Streams {
		m.Streams[i] = encodeStream(s)
	}
	if !b.Skipped.IsZero() {
		m.Dropped = []tailDropped{{Labels: map[string]string{}, Timestamp: b.Skipped.UTC().Format(time.RFC3339Nano)}}
	}
	if err := c.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return c.WriteJSON(m)
}
