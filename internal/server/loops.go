package server

import (
	"context"
	mrand "math/rand/v2"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/query/promql"
)

func (s *Server) flushLoop(ctx context.Context) error {
	// Stagger split ingesters started together so periodic flushes spread out
	// instead of hitting the catalog in synchronized waves.
	if !s.cfg.HasRole("query") && s.cfg.Ingest.FlushInterval > 0 {
		maxJitter := min(s.cfg.Ingest.FlushInterval/2, 2*time.Second)
		if maxJitter > 0 {
			jitter := time.Duration(mrand.Int64N(int64(maxJitter)))
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(jitter):
			}
		}
	}
	t := time.NewTicker(s.cfg.Ingest.FlushInterval)
	defer t.Stop()
	reqs := s.Store.FlushRequests()
	var retryCh <-chan time.Time
	var retryTimer *time.Timer
	stopRetry := func() {
		if retryTimer != nil {
			retryTimer.Stop()
			retryTimer = nil
			retryCh = nil
		}
	}
	defer stopRetry()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		case <-retryCh:
		case <-reqs:
			s.log.Debug("flush requested by hot buffer size")
		}
		stopRetry()
		if err := s.Store.Flush(ctx); err != nil && ctx.Err() == nil {
			s.flushErrors.Add(1)
			s.log.Error("flush failed (will retry)", "err", err)
			d := 500*time.Millisecond + time.Duration(mrand.IntN(500))*time.Millisecond
			retryTimer = time.NewTimer(d)
			retryCh = retryTimer.C
			continue
		}
		s.flushes.Add(1)
	}
}

func (s *Server) maintain(ctx context.Context, retention bool) error {
	if retention {
		if err := s.Store.ApplyRetention(ctx, time.Now()); err != nil {
			return err
		}
	}
	return s.Store.Compact(ctx, time.Now())
}

func (s *Server) compactLoop(ctx context.Context) error {
	t := time.NewTicker(s.cfg.Compact.Interval)
	defer t.Stop()
	lastRetention := time.Time{}
	holdAfter := s.cfg.Compact.Interval + 10*time.Second
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		doRet := time.Since(lastRetention) >= s.cfg.Compact.RetentionPeriod
		ran, err := s.Store.TryRunMaintenance(ctx, holdAfter, func(mctx context.Context) error {
			return s.maintain(mctx, doRet)
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.compactErrors.Add(1)
			s.log.Warn("lake maintenance failed (will retry)", "err", err)
			continue
		}
		if !ran {
			s.log.Debug("skipping lake maintenance: another node holds leader lease")
			continue
		}
		if doRet {
			lastRetention = time.Now()
		}
		s.compactions.Add(1)
	}
}

// enableResultsCache picks the results cache and split Valkey coordination:
//   - standalone (ingest and query in one process): an in-process LRU; the
//     process sees every write, so its own late-write marks suffice;
//   - split, with OBSD_REDIS_ADDR: queriers cache in Redis, ingesters mark
//     their late writes there, and compactors elect a single maintenance leader;
//   - split without Redis: no cache, since a querier alone cannot see the
//     ingesters' late writes (compactors on Postgres still coordinate via the
//     catalog lease table).
func (s *Server) enableResultsCache(ctx context.Context) error {
	ingestRole, queryRole := s.cfg.HasRole("ingest"), s.cfg.HasRole("query")
	if ingestRole && queryRole {
		return s.PromQL.EnableResultsCache()
	}
	addr := os.Getenv("OBSD_REDIS_ADDR")
	walAddr := os.Getenv("OBSD_WAL_REDIS_ADDR")
	if addr == "" {
		if ingestRole && walAddr != "" {
			wc := redis.NewClient(&redis.Options{Addr: walAddr, DialTimeout: 2 * time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second})
			return s.Store.EnableRedisWAL(ctx, wc)
		}
		return nil
	}
	c := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: 2 * time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second})
	if err := s.Store.EnableRedisCluster(ctx, c); err != nil {
		return err
	}
	s.Store.EnableRedisHistSync(c)
	if s.cfg.HasRole("compact") {
		s.Store.EnableRedisMaintenanceLease(c)
	}
	if ingestRole {
		wc := c
		if walAddr != "" && walAddr != addr {
			wc = redis.NewClient(&redis.Options{Addr: walAddr, DialTimeout: 2 * time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second})
		}
		if err := s.Store.EnableRedisWAL(ctx, wc); err != nil {
			return err
		}
	}
	if queryRole {
		s.log.Info("results cache", "backend", "redis", "addr", addr)
		return s.PromQL.EnableSharedResultsCache(c)
	}
	if ingestRole {
		late, err := promql.CacheLate()
		if err != nil {
			return err
		}
		s.log.Info("late-write marks", "backend", "redis", "addr", addr)
		s.Store.EnableRedisLateMarks(late, c)
	}
	return nil
}
