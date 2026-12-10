//go:build duckdb_arrow

package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
)

// fakeClaimPeer registers a peer whose handler gets the forwarded logs and
// the claim id; it answers after the origin's 500ms forward timeout.
func fakeClaimPeer(t *testing.T, mr *miniredis.Miniredis, ing testIngester, name string, handle func(id string, rows int) int) {
	t.Helper()
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		b, err := store.DecodeBatchWire(raw, store.SignalLogs)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(handle(r.Header.Get(ingest.PeerForwardIDHeader), len(b.Rows[store.Logs])))
	}))
	t.Cleanup(peer.Close)
	entry, _ := json.Marshal(store.IngesterEntry{URL: peer.URL, State: "active", BeatMs: time.Now().UnixMilli()})
	mr.HSet("obsd:ingesters", name, string(entry))
	ing.srv.Store.InvalidateCluster()
}

func claimTestLogs(n int) *store.Batch {
	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	b := &store.Batch{}
	for i := range n {
		b.Add(store.Logs, store.LogRow(&store.LogRecord{
			Tenant: "default", Ts: ts, ObservedTs: ts,
			StreamID: uint64(i + 1), ServiceName: "svc",
			Labels: model.Labels{{Name: "service_name", Value: "svc"}},
			Body:   "msg",
		}))
		b.Bytes += 100
	}
	return b
}

func lakeLogs(t *testing.T, ing testIngester) int {
	t.Helper()
	ctx := t.Context()
	if err := ing.srv.Store.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := ing.srv.Store.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.logs").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// The peer answers after the timeout and has not claimed the sub-batch yet:
// the origin claims it and writes it; the late peer must find the origin's
// claim and write nothing.
func TestPeerForwardTimeoutOriginWinsClaim(t *testing.T) {
	mr := miniredis.RunT(t)
	ing := startPeerIngester(t, t.TempDir(), mr.Addr(), "ing-claim-0")
	var peerWrote, peerRows atomic.Int64
	done := make(chan struct{})
	fakeClaimPeer(t, mr, ing, "ing-claim-late", func(id string, rows int) int {
		defer close(done)
		peerRows.Store(int64(rows))
		time.Sleep(700 * time.Millisecond)
		if ok, _ := ingClaim(mr, id, store.ForwardPeer); !ok {
			return http.StatusConflict
		}
		peerWrote.Add(int64(rows))
		return http.StatusNoContent
	})

	if err := ing.srv.Ingest.WriteLogs(t.Context(), claimTestLogs(20), 20); err != nil {
		t.Fatalf("WriteLogs: %v", err)
	}
	<-done
	if peerRows.Load() == 0 {
		t.Fatal("no rows were forwarded to the peer")
	}
	if n := lakeLogs(t, ing); n != 20 || peerWrote.Load() != 0 {
		t.Fatalf("origin wrote %d, peer wrote %d; want 20 and 0", n, peerWrote.Load())
	}
}

// The peer claimed the sub-batch and finishes after the timeout: the origin
// must wait for its outcome and not write the rows a second time.
func TestPeerForwardTimeoutPeerFinishesWrite(t *testing.T) {
	mr := miniredis.RunT(t)
	ing := startPeerIngester(t, t.TempDir(), mr.Addr(), "ing-claim-1")
	var peerRows atomic.Int64
	fakeClaimPeer(t, mr, ing, "ing-claim-slow", func(id string, rows int) int {
		if ok, _ := ingClaim(mr, id, store.ForwardPeer); !ok {
			return http.StatusConflict
		}
		time.Sleep(700 * time.Millisecond)
		peerRows.Store(int64(rows))
		_ = mr.Set("obsd:fwd:"+id, store.ForwardDone)
		return http.StatusNoContent
	})

	if err := ing.srv.Ingest.WriteLogs(t.Context(), claimTestLogs(20), 20); err != nil {
		t.Fatalf("WriteLogs: %v", err)
	}
	if n := lakeLogs(t, ing); peerRows.Load() == 0 || int64(n)+peerRows.Load() != 20 {
		t.Fatalf("origin wrote %d, peer wrote %d; want 20 in total, each once", n, peerRows.Load())
	}
}

// A peer that keeps its claim without reporting back leaves the outcome
// unknown: the write fails with a retryable error instead of a possible
// duplicate.
func TestPeerForwardStuckClaimIsRetryable(t *testing.T) {
	mr := miniredis.RunT(t)
	ing := startPeerIngester(t, t.TempDir(), mr.Addr(), "ing-claim-2")
	fakeClaimPeer(t, mr, ing, "ing-claim-stuck", func(id string, _ int) int {
		_, _ = ingClaim(mr, id, store.ForwardPeer)
		time.Sleep(1500 * time.Millisecond)
		return http.StatusNoContent
	})

	err := ing.srv.Ingest.WriteLogs(t.Context(), claimTestLogs(20), 20)
	if !errors.Is(err, ingest.ErrPeerUncertain) {
		t.Fatalf("WriteLogs err = %v, want ErrPeerUncertain", err)
	}
}

// The real peer endpoint refuses a sub-batch the origin has already claimed.
func TestPeerEndpointRefusesOriginClaim(t *testing.T) {
	mr := miniredis.RunT(t)
	ing := startPeerIngester(t, t.TempDir(), mr.Addr(), "ing-claim-3")
	frame, err := store.EncodeBatchWire(claimTestLogs(5))
	if err != nil {
		t.Fatal(err)
	}
	post := func(id string) int {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, ing.hs.URL+"/internal/v1/ingest/logs", bytes.NewReader(frame))
		req.Header.Set(ingest.PeerForwardHeader, "1")
		req.Header.Set(ingest.PeerForwardIDHeader, id)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	_ = mr.Set("obsd:fwd:taken", store.ForwardOrigin)
	if code := post("taken"); code != http.StatusConflict {
		t.Fatalf("claimed by origin: status %d, want 409", code)
	}
	if code := post("fresh"); code != http.StatusNoContent {
		t.Fatalf("fresh id: status %d, want 204", code)
	}
	if v, _ := mr.Get("obsd:fwd:fresh"); v != store.ForwardDone {
		t.Fatalf("claim after write = %q, want %q", v, store.ForwardDone)
	}
	if n := lakeLogs(t, ing); n != 5 {
		t.Fatalf("logs = %d, want 5 (the refused sub-batch must not be written)", n)
	}
}

// ingClaim is the peer side of store.ClaimForward against miniredis.
func ingClaim(mr *miniredis.Miniredis, id, who string) (bool, error) {
	key := "obsd:fwd:" + id
	if mr.Exists(key) {
		return false, nil
	}
	return true, mr.Set(key, who)
}
