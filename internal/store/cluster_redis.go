package store

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// Valkey cluster registry and dynamic ingester discovery for split mode.
//
// Ingesters register in the obsd:ingesters hash without an EXPIRE TTL so
// volatile-lru cache eviction never drops a live registration. Liveness is
// evaluated against Valkey's server clock (redis.call('TIME')) so host NTP
// skew cannot trigger premature orphan detection.

const (
	redisIngestersKey    = "obsd:ingesters"
	clusterDiscoverCache = 250 * time.Millisecond
	clusterStateActive   = "active"
	clusterStateDraining = "draining"
	clusterStateOrphaned = "orphaned"
)

// Peer describes one active ingester peer discovered in Valkey.
type Peer struct {
	NodeID string
	URL    string
}

// IngesterEntry is one ingester's cluster registration stored in obsd:ingesters.
type IngesterEntry struct {
	NodeID          string `json:"-"`
	URL             string `json:"url"`
	State           string `json:"state"` // "active" | "draining"
	BeatMs          int64  `json:"beat_ms"`
	Owner           string `json:"owner,omitempty"`
	TakeoverUntilMs int64  `json:"takeover_until_ms,omitempty"`
	Epoch           int64  `json:"epoch,omitempty"`
}

var clusterHeartbeatScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cur = redis.call('HGET', KEYS[1], ARGV[1])
local epoch = tonumber(ARGV[4])
if cur then
  local obj = cjson.decode(cur)
  if obj.owner and obj.owner ~= '' and (tonumber(obj.epoch or 0) > epoch) then
    return -1
  end
  if obj.epoch and tonumber(obj.epoch) > epoch then
    epoch = tonumber(obj.epoch)
  end
end
local payload = cjson.encode({url=ARGV[2], state=ARGV[3], beat_ms=now, epoch=epoch})
redis.call('HSET', KEYS[1], ARGV[1], payload)
return now`)

var clusterDeregisterScript = redis.NewScript(`
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if not cur then
  return 0
end
local obj = cjson.decode(cur)
if obj.owner and obj.owner ~= '' and obj.owner ~= ARGV[1] then
  return 0
end
return redis.call('HDEL', KEYS[1], ARGV[1])`)

var clusterListScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local all = redis.call('HGETALL', KEYS[1])
return {now, all}`)

var clusterClaimOrphanScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local ttl = tonumber(ARGV[2])
local hold = tonumber(ARGV[3])
local all = redis.call('HGETALL', KEYS[1])
for i = 1, #all, 2 do
  local id = all[i]
  local obj = cjson.decode(all[i+1])
  if id ~= ARGV[1] and (now - tonumber(obj.beat_ms or 0) > ttl) then
    local until_ms = tonumber(obj.takeover_until_ms or 0)
    if until_ms == 0 or now >= until_ms then
      local epoch = tonumber(obj.epoch or 0) + 1
      obj.epoch = epoch
      obj.owner = ARGV[1]
      obj.takeover_until_ms = now + hold
      redis.call('HSET', KEYS[1], id, cjson.encode(obj))
      return {id, tostring(epoch)}
    end
  end
end
return {}`)

var clusterFinishTakeoverScript = redis.NewScript(`
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if not cur then
  return 0
end
local obj = cjson.decode(cur)
if obj.owner == ARGV[2] and tonumber(obj.epoch or 0) == tonumber(ARGV[3]) then
  return redis.call('HDEL', KEYS[1], ARGV[1])
end
return 0`)

type redisCluster struct {
	c         redis.UniversalClient
	nodeID    string
	url       string
	heartbeat time.Duration
	leaseTTL  time.Duration
	log       *slog.Logger

	mu       sync.Mutex
	state    string
	epoch    int64
	fenced   bool
	draining atomic.Bool
	stop     chan struct{}
	done     chan struct{}

	discMu     sync.Mutex
	discAt     time.Time
	discURLs   []string
	discActive []Peer
	discOrph   bool
	discValid  bool
}

func newRedisCluster(c redis.UniversalClient, nodeID, advertiseURL string, heartbeat, leaseTTL time.Duration, log *slog.Logger) *redisCluster {
	return &redisCluster{
		c: c, nodeID: nodeID, url: advertiseURL,
		heartbeat: heartbeat, leaseTTL: leaseTTL, log: log,
		state: clusterStateActive,
	}
}

func (rc *redisCluster) beatOnce(ctx context.Context) error {
	rc.mu.Lock()
	state, epoch := rc.state, rc.epoch
	rc.mu.Unlock()
	res, err := clusterHeartbeatScript.Run(ctx, rc.c, []string{redisIngestersKey}, rc.nodeID, rc.url, state, epoch).Int64()
	if err != nil {
		return err
	}
	if res == -1 {
		rc.mu.Lock()
		rc.fenced = true
		rc.mu.Unlock()
		return fmt.Errorf("ingester %s fenced out by newer takeover epoch", rc.nodeID)
	}
	return nil
}

func (rc *redisCluster) startHeartbeat(ctx context.Context) error {
	if err := rc.beatOnce(ctx); err != nil {
		return err
	}
	rc.mu.Lock()
	if rc.stop != nil {
		rc.mu.Unlock()
		return nil
	}
	rc.stop = make(chan struct{})
	rc.done = make(chan struct{})
	stop, done := rc.stop, rc.done
	rc.mu.Unlock()
	go func() { //nolint:gosec // G118: heartbeats go on until stop, not until the caller returns
		defer close(done)
		t := time.NewTicker(rc.heartbeat)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				bctx, cancel := context.WithTimeout(context.Background(), rc.heartbeat)
				if err := rc.beatOnce(bctx); err != nil && rc.log != nil {
					rc.log.Warn("cluster heartbeat failed", "node", rc.nodeID, "err", err)
				}
				cancel()
			}
		}
	}()
	return nil
}

func (rc *redisCluster) setDraining(ctx context.Context) {
	rc.draining.Store(true)
	rc.mu.Lock()
	rc.state = clusterStateDraining
	hasLoop := rc.stop != nil
	rc.mu.Unlock()
	if hasLoop {
		_ = rc.beatOnce(ctx)
	}
}

func (rc *redisCluster) isDraining() bool {
	return rc.draining.Load()
}

func (rc *redisCluster) stopHeartbeat(ctx context.Context, deregister bool) {
	rc.mu.Lock()
	stop, done := rc.stop, rc.done
	rc.stop, rc.done = nil, nil
	rc.mu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
	if deregister && rc.url != "" {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_ = clusterDeregisterScript.Run(dctx, rc.c, []string{redisIngestersKey}, rc.nodeID).Err()
		cancel()
	}
}

func (rc *redisCluster) list(ctx context.Context) (nowMs int64, entries []IngesterEntry, err error) {
	raw, err := clusterListScript.Run(ctx, rc.c, []string{redisIngestersKey}).Result()
	if err != nil {
		return 0, nil, err
	}
	pair, ok := raw.([]any)
	if !ok || len(pair) != 2 {
		return 0, nil, fmt.Errorf("unexpected cluster list response")
	}
	nowMs, err = anyToInt64(pair[0])
	if err != nil {
		return 0, nil, err
	}
	flat, ok := pair[1].([]any)
	if !ok {
		return nowMs, nil, nil
	}
	entries = make([]IngesterEntry, 0, len(flat)/2)
	for i := 0; i+1 < len(flat); i += 2 {
		id, _ := flat[i].(string)
		val, _ := flat[i+1].(string)
		var e IngesterEntry
		if json.Unmarshal([]byte(val), &e) == nil {
			e.NodeID = id
			entries = append(entries, e)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].NodeID < entries[j].NodeID })
	return nowMs, entries, nil
}

func anyToInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case string:
		return strconv.ParseInt(x, 10, 64)
	default:
		return 0, fmt.Errorf("unexpected int64 type %T", v)
	}
}

func (rc *redisCluster) invalidate() {
	rc.discMu.Lock()
	rc.discValid = false
	rc.discMu.Unlock()
}

func (rc *redisCluster) discover(ctx context.Context) (urls []string, hasOrphaned bool, err error) {
	rc.discMu.Lock()
	if rc.discValid && time.Since(rc.discAt) < clusterDiscoverCache {
		urls = append([]string(nil), rc.discURLs...)
		hasOrphaned = rc.discOrph
		rc.discMu.Unlock()
		return urls, hasOrphaned, nil
	}
	rc.discMu.Unlock()

	nowMs, entries, err := rc.list(ctx)
	if err != nil {
		return nil, false, err
	}
	ttlMs := rc.leaseTTL.Milliseconds()
	urls = make([]string, 0, len(entries))
	active := make([]Peer, 0, len(entries))
	for _, e := range entries {
		if nowMs-e.BeatMs > ttlMs {
			hasOrphaned = true
			continue
		}
		if e.URL != "" {
			urls = append(urls, e.URL)
			if e.State == clusterStateActive {
				active = append(active, Peer{NodeID: e.NodeID, URL: e.URL})
			}
		}
	}
	rc.discMu.Lock()
	rc.discAt = time.Now()
	rc.discURLs = append([]string(nil), urls...)
	rc.discActive = append([]Peer(nil), active...)
	rc.discOrph = hasOrphaned
	rc.discValid = true
	rc.discMu.Unlock()
	return urls, hasOrphaned, nil
}

func (rc *redisCluster) activePeers(ctx context.Context) ([]Peer, error) {
	if _, _, err := rc.discover(ctx); err != nil {
		return nil, err
	}
	rc.discMu.Lock()
	peers := append([]Peer(nil), rc.discActive...)
	rc.discMu.Unlock()
	return peers, nil
}

func (rc *redisCluster) claimOrphan(ctx context.Context, hold time.Duration) (deadNode string, epoch int64, ok bool, err error) {
	raw, err := clusterClaimOrphanScript.Run(ctx, rc.c, []string{redisIngestersKey}, rc.nodeID, rc.leaseTTL.Milliseconds(), hold.Milliseconds()).Result()
	if err != nil {
		return "", 0, false, err
	}
	pair, okPair := raw.([]any)
	if !okPair || len(pair) != 2 {
		return "", 0, false, nil
	}
	deadNode, _ = pair[0].(string)
	epoch, err = anyToInt64(pair[1])
	if err != nil || deadNode == "" {
		return "", 0, false, err
	}
	return deadNode, epoch, true, nil
}

func (rc *redisCluster) finishTakeover(ctx context.Context, deadNode string, epoch int64) error {
	return clusterFinishTakeoverScript.Run(ctx, rc.c, []string{redisIngestersKey}, deadNode, rc.nodeID, epoch).Err()
}

// EnableRedisCluster attaches Valkey cluster discovery and, on ingest nodes with
// OBSD_ADVERTISE_URL set, registers this ingester and starts its heartbeat loop.
func (s *Store) EnableRedisCluster(ctx context.Context, c redis.UniversalClient) error {
	rc := newRedisCluster(c, s.leaseNodeID, s.advertiseURL, s.leaseHeartbeat, s.leaseTTL, s.log)
	s.cluster = rc
	if s.cfg.HasRole("ingest") && s.advertiseURL != "" {
		if err := rc.startHeartbeat(ctx); err != nil {
			return err
		}
	}
	return nil
}

// BeginDrain marks this ingester as draining in Valkey so peers stop forwarding
// new writes to it while /internal/v1/hot continues serving until shutdown.
func (s *Store) BeginDrain(ctx context.Context) {
	if s.cluster != nil {
		s.cluster.setDraining(ctx)
	}
}

// IsDraining reports whether this ingester has started draining for shutdown.
func (s *Store) IsDraining() bool {
	return s.cluster != nil && s.cluster.isDraining()
}

// ActivePeers returns this node's ID and the active ingester peers from Valkey.
func (s *Store) ActivePeers(ctx context.Context) (selfID string, peers []Peer, err error) {
	if s.cluster == nil {
		return s.leaseNodeID, nil, nil
	}
	peers, err = s.cluster.activePeers(ctx)
	return s.leaseNodeID, peers, err
}

// InvalidateCluster clears the short Valkey discovery cache so the next peer
// lookup refreshes immediately.
func (s *Store) InvalidateCluster() {
	if s.cluster != nil {
		s.cluster.invalidate()
	}
}

func (s *Store) stopCluster(ctx context.Context, deregister bool) {
	if s.cluster != nil {
		s.cluster.stopHeartbeat(ctx, deregister)
	}
}

// ClusterIngesterCounts returns the active, draining and orphaned ingester
// counts observed in Valkey for self-metrics.
func (s *Store) ClusterIngesterCounts(ctx context.Context) map[string]int64 {
	counts := map[string]int64{
		clusterStateActive:   0,
		clusterStateDraining: 0,
		clusterStateOrphaned: 0,
	}
	if s.cluster == nil {
		return counts
	}
	nowMs, entries, err := s.cluster.list(ctx)
	if err != nil {
		return counts
	}
	ttlMs := s.leaseTTL.Milliseconds()
	for _, e := range entries {
		if nowMs-e.BeatMs > ttlMs {
			counts[clusterStateOrphaned]++
		} else if e.State == clusterStateDraining {
			counts[clusterStateDraining]++
		} else {
			counts[clusterStateActive]++
		}
	}
	return counts
}
