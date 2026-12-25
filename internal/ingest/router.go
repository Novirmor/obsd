package ingest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/klauspost/compress/s2"

	"github.com/novirmor/obsd/internal/envvar"
	"github.com/novirmor/obsd/internal/store"
)

// PeerForwardHeader marks an internal single-hop peer-forwarded ingest request.
// Receiving ingesters must never re-forward requests carrying this header.
const PeerForwardHeader = "X-Obsd-Peer-Forward"

// PeerForwardIDHeader carries the id of one forwarded sub-batch; the peer and
// the origin claim it in Valkey so that only one of them writes the rows
// (store.ClaimForward).
const PeerForwardIDHeader = "X-Obsd-Forward-Id"

// ErrPeerUncertain refuses a write whose forwarded part a peer may or may not
// have written: the peer claimed it and did not report back in time. Clients
// retry it (503); writing it locally could duplicate the rows.
var ErrPeerUncertain = errors.New("peer forward outcome unknown, retry later")

// forwardSettlePoll is how often a failed forward rechecks the peer's claim.
const forwardSettlePoll = 20 * time.Millisecond

const ringVirtualNodes = 128

// PeerForwardFromEnv reads OBSD_PEER_FORWARD and OBSD_PEER_FORWARD_TIMEOUT.
func PeerForwardFromEnv() (enabled bool, timeout time.Duration, err error) {
	mode, err := envvar.Enum("OBSD_PEER_FORWARD", "on", "on", "off")
	if err != nil {
		return false, 0, err
	}
	timeout, err = envvar.Duration("OBSD_PEER_FORWARD_TIMEOUT", 750*time.Millisecond, time.Millisecond, true)
	if err != nil {
		return false, 0, err
	}
	return mode == "on", timeout, nil
}

type ringEntry struct {
	hash uint64
	peer store.Peer
}

type hashRing struct {
	peers   []store.Peer
	entries []ringEntry
}

func newHashRing(peers []store.Peer) *hashRing {
	sorted := append([]store.Peer(nil), peers...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].NodeID < sorted[j].NodeID })
	entries := make([]ringEntry, 0, len(sorted)*ringVirtualNodes)
	for _, p := range sorted {
		for v := range ringVirtualNodes {
			h := xxhash.Sum64String(p.NodeID + "#" + strconv.Itoa(v))
			entries = append(entries, ringEntry{hash: h, peer: p})
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].hash != entries[j].hash {
			return entries[i].hash < entries[j].hash
		}
		return entries[i].peer.NodeID < entries[j].peer.NodeID
	})
	return &hashRing{peers: sorted, entries: entries}
}

func (r *hashRing) owner(key uint64) store.Peer {
	if len(r.entries) == 0 {
		return store.Peer{}
	}
	idx := sort.Search(len(r.entries), func(i int) bool { return r.entries[i].hash >= key })
	if idx == len(r.entries) {
		idx = 0
	}
	return r.entries[idx].peer
}

func shardKeyUint64(tenant string, id uint64) uint64 {
	var buf [64]byte
	b := append(buf[:0], tenant...)
	b = append(b, 0)
	b = binary.LittleEndian.AppendUint64(b, id)
	return xxhash.Sum64(b)
}

func shardKeyString(tenant, id string) uint64 {
	var buf [96]byte
	b := append(buf[:0], tenant...)
	b = append(b, 0)
	b = append(b, id...)
	return xxhash.Sum64(b)
}

// PeerMetricsPayload is the gob+S2 wire payload for forwarded metrics series.
// Gob preserves NaN / StaleNaN / Inf float64 values losslessly.
type PeerMetricsPayload struct {
	Tenant string
	Series []Series
	Meta   []Metadata
}

// EncodePeerMetrics encodes a PeerMetricsPayload with gob + S2 compression.
func EncodePeerMetrics(p PeerMetricsPayload) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(p); err != nil {
		return nil, err
	}
	return s2.Encode(nil, buf.Bytes()), nil //nolint:staticcheck // SA1019: MinLZ blocks would be a new wire and WAL format
}

// DecodePeerMetrics decodes an S2-compressed gob PeerMetricsPayload.
func DecodePeerMetrics(frame []byte, maxBytes int64) (PeerMetricsPayload, error) {
	var p PeerMetricsPayload
	n, err := s2.DecodedLen(frame)
	if err != nil {
		return p, fmt.Errorf("peer metrics length: %w", err)
	}
	if maxBytes > 0 && int64(n) > maxBytes*MaxDecodedFactor {
		return p, fmt.Errorf("%w: peer metrics payload %d bytes", ErrDecodedTooLarge, n)
	}
	raw, err := s2.Decode(nil, frame)
	if err != nil {
		return p, fmt.Errorf("peer metrics decompress: %w", err)
	}
	if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&p); err != nil {
		return p, fmt.Errorf("peer metrics decode: %w", err)
	}
	return p, nil
}

type signalForwardStats struct {
	ok, localFallback, err atomic.Int64
}

// Router shards ingest batches across active peers using consistent hashing,
// forwarding non-local partitions over HTTP with automatic local fallback.
type Router struct {
	st      *store.Store
	timeout time.Duration
	client  *http.Client
	log     *slog.Logger

	ringMu sync.RWMutex
	ring   *hashRing

	stats map[string]*signalForwardStats
}

// NewRouter constructs a consistent-hash peer router with persistent HTTP connections.
// UsePeerClient replaces the client for other nodes, for TLS and tokens. Call
// it before the first request.
func (r *Router) UsePeerClient(make func(*http.Transport) *http.Client) {
	r.client = make(newPeerTransport(r.timeout))
}

func newPeerTransport(timeout time.Duration) *http.Transport {
	return &http.Transport{
		DialContext:         (&net.Dialer{Timeout: min(timeout, 2*time.Second), KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}
}

func NewRouter(st *store.Store, timeout time.Duration, log *slog.Logger) *Router {
	if timeout <= 0 {
		timeout = 750 * time.Millisecond
	}
	return &Router{
		st:      st,
		timeout: timeout,
		client:  &http.Client{Transport: newPeerTransport(timeout)},
		log:     log,
		stats: map[string]*signalForwardStats{
			store.SignalMetrics: {},
			store.SignalLogs:    {},
			store.SignalTraces:  {},
		},
	}
}

func (r *Router) getRing(peers []store.Peer) *hashRing {
	r.ringMu.RLock()
	cur := r.ring
	if cur != nil && slices.Equal(cur.peers, peers) {
		r.ringMu.RUnlock()
		return cur
	}
	r.ringMu.RUnlock()

	next := newHashRing(peers)
	r.ringMu.Lock()
	r.ring = next
	r.ringMu.Unlock()
	return next
}

// Stats returns per-signal forward outcomes ("ok", "local_fallback", "error").
func (r *Router) Stats() map[string]map[string]int64 {
	out := make(map[string]map[string]int64, len(r.stats))
	for sig, st := range r.stats {
		out[sig] = map[string]int64{
			"ok":             st.ok.Load(),
			"local_fallback": st.localFallback.Load(),
			"error":          st.err.Load(),
		}
	}
	return out
}

func (r *Router) activeRing(ctx context.Context) (selfID string, ring *hashRing, ok bool) {
	if r == nil || r.st == nil {
		return "", nil, false
	}
	selfID, peers, err := r.st.ActivePeers(ctx)
	if err != nil || len(peers) <= 1 {
		return selfID, nil, false
	}
	return selfID, r.getRing(peers), true
}

// RouteMetrics partitions series by (tenant, series_id), forwards remote
// partitions in parallel, and returns the local series slice plus remote counts.
func (r *Router) RouteMetrics(ctx context.Context, tenant string, series []Series, meta []Metadata) (local []Series, localMeta []Metadata, remoteRes Result, err error) {
	selfID, ring, ok := r.activeRing(ctx)
	if !ok {
		return series, meta, Result{}, nil
	}
	byPeer := map[store.Peer][]Series{}
	for i := range series {
		id, name, ls := series[i].identity()
		if name == "" {
			id = ls.Hash()
		}
		key := shardKeyUint64(tenant, id)
		owner := ring.owner(key)
		if owner.NodeID == "" || owner.NodeID == selfID {
			local = append(local, series[i])
		} else {
			series[i].expand() // the peer needs the labels
			byPeer[owner] = append(byPeer[owner], series[i])
		}
	}
	if len(byPeer) == 0 {
		return series, meta, Result{}, nil
	}
	if len(local) > 0 {
		localMeta = meta
	}

	type peerOut struct {
		peer store.Peer
		res  Result
		err  error
	}
	ids := forwardIDs(byPeer)
	outCh := make(chan peerOut, len(byPeer))
	var wg sync.WaitGroup
	for peer, pSeries := range byPeer {
		wg.Add(1)
		go func(p store.Peer, ss []Series) {
			defer wg.Done()
			payload, encErr := EncodePeerMetrics(PeerMetricsPayload{Tenant: tenant, Series: ss, Meta: meta})
			if encErr != nil {
				outCh <- peerOut{peer: p, err: encErr}
				return
			}
			var res Result
			postErr := r.postPeer(ctx, p.URL+"/internal/v1/ingest/metrics", ids[p], payload, &res)
			outCh <- peerOut{peer: p, res: res, err: postErr}
		}(peer, pSeries)
	}
	wg.Wait()
	close(outCh)

	st := r.stats[store.SignalMetrics]
	for o := range outCh {
		if o.err == nil {
			st.ok.Add(1)
			remoteRes.Samples += o.res.Samples
			remoteRes.Histograms += o.res.Histograms
			remoteRes.Rejected += o.res.Rejected
			if remoteRes.Reason == "" {
				remoteRes.Reason = o.res.Reason
			}
			continue
		}
		if isClientReject(o.err) {
			st.err.Add(1)
			return nil, nil, Result{}, o.err
		}
		r.st.InvalidateCluster()
		writeLocal, err := r.settleFailedForward(ctx, ids[o.peer])
		if err != nil {
			st.err.Add(1)
			if r.log != nil {
				r.log.Warn("peer forward metrics outcome unknown", "peer", o.peer.NodeID, "err", o.err, "settle", err)
			}
			return nil, nil, Result{}, err
		}
		if !writeLocal { // the peer wrote it before the origin could claim it
			st.ok.Add(1)
			samples, hists := countPoints(byPeer[o.peer])
			remoteRes.Samples += samples
			remoteRes.Histograms += hists
			continue
		}
		st.localFallback.Add(1)
		if r.log != nil {
			r.log.Warn("peer forward metrics failed, falling back locally", "peer", o.peer.NodeID, "err", o.err)
		}
		local = append(local, byPeer[o.peer]...)
		localMeta = meta
	}
	return local, localMeta, remoteRes, nil
}

// RouteLogs splits a log batch by (tenant, stream_id) and forwards non-local rows.
func (r *Router) RouteLogs(ctx context.Context, b *store.Batch) (*store.Batch, error) {
	return r.routeBatch(ctx, store.SignalLogs, store.Logs, "/internal/v1/ingest/logs", b, func(row []any) uint64 {
		tenant, _ := row[0].(string)
		streamID, _ := row[3].(uint64)
		return shardKeyUint64(tenant, streamID)
	})
}

// RouteTraces splits a trace batch by (tenant, trace_id) and forwards non-local rows.
func (r *Router) RouteTraces(ctx context.Context, b *store.Batch) (*store.Batch, error) {
	return r.routeBatch(ctx, store.SignalTraces, store.Spans, "/internal/v1/ingest/traces", b, func(row []any) uint64 {
		tenant, _ := row[0].(string)
		traceID, _ := row[1].(string)
		return shardKeyString(tenant, traceID)
	})
}

func (r *Router) routeBatch(ctx context.Context, signal string, tb *store.Table, path string, b *store.Batch, keyFn func([]any) uint64) (*store.Batch, error) {
	if b == nil {
		return nil, nil
	}
	rows := b.Rows[tb]
	if len(rows) == 0 {
		return b, nil
	}
	selfID, ring, ok := r.activeRing(ctx)
	if !ok {
		return b, nil
	}

	var localRows [][]any
	byPeer := map[store.Peer][][]any{}
	for _, row := range rows {
		owner := ring.owner(keyFn(row))
		if owner.NodeID == "" || owner.NodeID == selfID {
			localRows = append(localRows, row)
		} else {
			byPeer[owner] = append(byPeer[owner], row)
		}
	}
	if len(byPeer) == 0 {
		return b, nil
	}

	avgBytes := max(b.Bytes/int64(len(rows)), 1)
	type peerOut struct {
		peer store.Peer
		err  error
	}
	ids := forwardIDs(byPeer)
	outCh := make(chan peerOut, len(byPeer))
	var wg sync.WaitGroup
	for peer, pRows := range byPeer {
		wg.Add(1)
		go func(p store.Peer, subRows [][]any) {
			defer wg.Done()
			sub := &store.Batch{
				Rows:  map[*store.Table][][]any{tb: subRows},
				Bytes: avgBytes * int64(len(subRows)),
			}
			frame, encErr := store.EncodeBatchWire(sub)
			if encErr != nil {
				outCh <- peerOut{peer: p, err: encErr}
				return
			}
			postErr := r.postPeer(ctx, p.URL+path, ids[p], frame, nil)
			outCh <- peerOut{peer: p, err: postErr}
		}(peer, pRows)
	}
	wg.Wait()
	close(outCh)

	st := r.stats[signal]
	for o := range outCh {
		if o.err == nil {
			st.ok.Add(1)
			continue
		}
		if isClientReject(o.err) {
			st.err.Add(1)
			return nil, o.err
		}
		r.st.InvalidateCluster()
		writeLocal, err := r.settleFailedForward(ctx, ids[o.peer])
		if err != nil {
			st.err.Add(1)
			if r.log != nil {
				r.log.Warn("peer forward batch outcome unknown", "signal", signal, "peer", o.peer.NodeID, "err", o.err, "settle", err)
			}
			return nil, err
		}
		if !writeLocal { // the peer wrote it before the origin could claim it
			st.ok.Add(1)
			continue
		}
		st.localFallback.Add(1)
		if r.log != nil {
			r.log.Warn("peer forward batch failed, falling back locally", "signal", signal, "peer", o.peer.NodeID, "err", o.err)
		}
		localRows = append(localRows, byPeer[o.peer]...)
	}
	if len(localRows) == 0 {
		return &store.Batch{}, nil
	}
	return &store.Batch{
		Rows:  map[*store.Table][][]any{tb: localRows},
		Bytes: avgBytes * int64(len(localRows)),
	}, nil
}

type peerRejectError struct {
	err error
}

func (e peerRejectError) Error() string { return e.err.Error() }
func (e peerRejectError) Unwrap() error { return e.err }

func isClientReject(err error) bool {
	var r peerRejectError
	return errors.As(err, &r)
}

func (r *Router) postPeer(ctx context.Context, url, id string, body []byte, out any) error {
	pctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(pctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(PeerForwardHeader, "1")
	req.Header.Set(PeerForwardIDHeader, id)
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK, http.StatusNoContent:
		if out != nil {
			return json.NewDecoder(resp.Body).Decode(out)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	case http.StatusBadRequest:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return peerRejectError{fmt.Errorf("%w: %s", ErrBadRequest, bytes.TrimSpace(msg))}
	case http.StatusRequestEntityTooLarge:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return peerRejectError{fmt.Errorf("%w: %s", store.ErrRequestTooLarge, bytes.TrimSpace(msg))}
	case http.StatusTooManyRequests:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return peerRejectError{limited(errors.New(string(bytes.TrimSpace(msg))))}
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("peer %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
}

// countPoints counts the samples and histograms of series.
func countPoints(series []Series) (samples, hists int) {
	for _, ser := range series {
		samples += len(ser.Samples)
		hists += len(ser.Histograms)
	}
	return samples, hists
}

// forwardIDs gives each peer's sub-batch of one request its own claim id.
func forwardIDs[T any](byPeer map[store.Peer]T) map[store.Peer]string {
	ids := make(map[store.Peer]string, len(byPeer))
	for p := range byPeer {
		ids[p] = rand.Text()
	}
	return ids
}

// settleFailedForward decides who writes a sub-batch whose forward failed
// without a client error. The origin writes it locally only if it wins the
// claim; if the peer has marked it done, nobody writes it again. A peer that
// holds the claim past the forward timeout leaves the outcome unknown, and
// the request fails with ErrPeerUncertain so the client retries it.
// Without the Valkey cluster there are no claims and the origin falls back
// as before.
func (r *Router) settleFailedForward(ctx context.Context, id string) (writeLocal bool, err error) {
	deadline := time.Now().Add(r.timeout)
	for {
		won, cur, err := r.st.ClaimForward(ctx, id, store.ForwardOrigin)
		switch {
		case errors.Is(err, store.ErrNoForwardClaims):
			return true, nil
		case err != nil:
			return false, fmt.Errorf("%w: %w", ErrPeerUncertain, err)
		case won:
			return true, nil
		case cur == store.ForwardDone:
			return false, nil
		case cur == "": // the peer released its claim in between
			continue
		}
		if time.Now().After(deadline) {
			return false, ErrPeerUncertain
		}
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("%w: %w", ErrPeerUncertain, ctx.Err())
		case <-time.After(forwardSettlePoll):
		}
	}
}
