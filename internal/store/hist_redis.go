package store

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Valkey propagation of native-histogram metric names in split mode.
//
// Ingesters call NoteHistogramMetric as soon as a histogram sample is accepted,
// before the first lake flush. Publishing new (tenant, metric) pairs to Valkey
// lets split queriers route queries for brand-new histogram metrics to the
// Prometheus engine immediately instead of waiting up to one flush interval.
// Keys carry no EXPIRE TTL so volatile-lru cache eviction never drops them.

const (
	redisHistSeqKey   = "obsd:hist:seq"
	redisHistNamesKey = "obsd:hist:names"
)

var histAddScript = redis.NewScript(`
if redis.call('SADD', KEYS[1], ARGV[1]) == 1 then
  return redis.call('INCR', KEYS[2])
end
return 0`)

type redisHistSync struct {
	c   redis.UniversalClient
	log *slog.Logger

	mu      sync.Mutex
	sent    map[string]struct{}
	pending map[string]struct{}
	notify  chan struct{}
	stop    chan struct{}
	done    chan struct{}

	readMu  sync.Mutex
	lastSeq int64
}

func newRedisHistSync(c redis.UniversalClient, log *slog.Logger) *redisHistSync {
	h := &redisHistSync{
		c:       c,
		log:     log,
		sent:    map[string]struct{}{},
		pending: map[string]struct{}{},
		notify:  make(chan struct{}, 1),
	}
	return h
}

func (h *redisHistSync) start() {
	h.mu.Lock()
	if h.stop != nil {
		h.mu.Unlock()
		return
	}
	h.stop = make(chan struct{})
	h.done = make(chan struct{})
	stop, done := h.stop, h.done
	h.mu.Unlock()
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-h.notify:
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				if err := h.publish(ctx); err != nil && h.log != nil {
					h.log.Warn("publish hot histogram metric names", "err", err)
				}
				cancel()
			}
		}
	}()
}

func (h *redisHistSync) close() {
	h.mu.Lock()
	stop, done := h.stop, h.done
	h.stop, h.done = nil, nil
	h.mu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
}

func (h *redisHistSync) note(tenant, metric string) {
	if tenant == "" || metric == "" {
		return
	}
	entry := tenant + "\x00" + metric
	h.mu.Lock()
	if _, ok := h.sent[entry]; ok {
		h.mu.Unlock()
		return
	}
	h.pending[entry] = struct{}{}
	h.mu.Unlock()
	select {
	case h.notify <- struct{}{}:
	default:
	}
}

func (h *redisHistSync) publish(ctx context.Context) error {
	h.mu.Lock()
	if len(h.pending) == 0 {
		h.mu.Unlock()
		return nil
	}
	batch := make([]string, 0, len(h.pending))
	for k := range h.pending {
		batch = append(batch, k)
	}
	h.pending = map[string]struct{}{}
	h.mu.Unlock()

	for i, entry := range batch {
		if err := histAddScript.Run(ctx, h.c, []string{redisHistNamesKey, redisHistSeqKey}, entry).Err(); err != nil {
			h.mu.Lock()
			for _, rem := range batch[i:] {
				h.pending[rem] = struct{}{}
			}
			h.mu.Unlock()
			return err
		}
		h.mu.Lock()
		h.sent[entry] = struct{}{}
		h.mu.Unlock()
	}
	return nil
}

func (h *redisHistSync) sync(ctx context.Context, ix *seriesIndex) error {
	seqStr, err := h.c.Get(ctx, redisHistSeqKey).Result()
	if errors.Is(err, redis.Nil) {
		return nil
	}
	if err != nil {
		return err
	}
	seq, err := strconv.ParseInt(seqStr, 10, 64)
	if err != nil || seq <= 0 {
		return err
	}
	h.readMu.Lock()
	defer h.readMu.Unlock()
	if seq <= h.lastSeq {
		return nil
	}
	members, err := h.c.SMembers(ctx, redisHistNamesKey).Result()
	if err != nil {
		return err
	}
	for _, m := range members {
		if tenant, metric, ok := strings.Cut(m, "\x00"); ok {
			ix.noteHistogram(tenant, metric)
		}
	}
	h.lastSeq = seq
	return nil
}

// EnableRedisHistSync enables Valkey propagation of hot native-histogram metric
// names between ingesters and queriers.
func (s *Store) EnableRedisHistSync(c redis.UniversalClient) {
	hs := newRedisHistSync(c, s.log)
	if s.cfg.HasRole("ingest") {
		hs.start()
	}
	s.histSync = hs
}

func (s *Store) stopHistSync() {
	if s.histSync != nil {
		s.histSync.close()
	}
}
