package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/novirmor/obsd/internal/sqlb"
)

// Singleton leader lease for background lake maintenance (Compact and
// ApplyRetention). Concurrent compactors fail with DuckLake transaction
// conflicts when merging the same adjacent files, and redundant retention
// passes invalidate the shared query cache unnecessarily.
//
// In Valkey mode, the lease uses Valkey's own clock (redis.call('TIME')) in a
// hash without an EXPIRE TTL so volatile-lru cache eviction never drops it and
// host NTP skew cannot cause split-brain compaction. On a Postgres catalog
// without Valkey, a single-row lease table inside the DuckLake metadata schema
// uses Postgres clock_timestamp() for the same guarantees.

const (
	redisCompactLeaderKey = "obsd:compact:leader"
	maintRunLeaseTTL      = 60 * time.Second
	maintRenewInterval    = 15 * time.Second
)

type maintenanceLease interface {
	acquire(ctx context.Context, ttl time.Duration) (bool, error)
	release(ctx context.Context) error
}

var compactAcquireScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cur = redis.call('HGET', KEYS[1], 'owner')
local until_ms = tonumber(redis.call('HGET', KEYS[1], 'until_ms') or '0')
if (not cur) or cur == '' or cur == ARGV[1] or now >= until_ms then
  redis.call('HSET', KEYS[1], 'owner', ARGV[1], 'until_ms', tostring(now + tonumber(ARGV[2])))
  return 1
end
return 0`)

var compactReleaseScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0`)

type redisMaintenanceLease struct {
	c      redis.UniversalClient
	nodeID string
}

func (l *redisMaintenanceLease) acquire(ctx context.Context, ttl time.Duration) (bool, error) {
	ms := max(ttl.Milliseconds(), 1)
	n, err := compactAcquireScript.Run(ctx, l.c, []string{redisCompactLeaderKey}, l.nodeID, ms).Int64()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

func (l *redisMaintenanceLease) release(ctx context.Context) error {
	return compactReleaseScript.Run(ctx, l.c, []string{redisCompactLeaderKey}, l.nodeID).Err()
}

type pgMaintenanceLease struct {
	db     *sql.DB
	nodeID string

	mu     sync.Mutex
	inited bool
}

func newPGMaintenanceLease(db *sql.DB, nodeID string) *pgMaintenanceLease {
	return &pgMaintenanceLease{db: db, nodeID: sanitizeLeaseOwner(nodeID)}
}

func sanitizeLeaseOwner(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return "node"
	}
	return b.String()
}

func (l *pgMaintenanceLease) ensureInit(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inited {
		return nil
	}
	for _, stmt := range []sqlb.SQL{
		sqlb.Fmt("CALL postgres_execute(%s, %s)", sqlb.Str(metadataDB), sqlb.Str("CREATE TABLE IF NOT EXISTS ducklake_maintenance_lease (id INT PRIMARY KEY, owner TEXT NOT NULL, until_ms BIGINT NOT NULL)")),
		sqlb.Fmt("CALL postgres_execute(%s, %s)", sqlb.Str(metadataDB), sqlb.Str("INSERT INTO ducklake_maintenance_lease (id, owner, until_ms) VALUES (1, '', 0) ON CONFLICT (id) DO NOTHING")),
	} {
		if _, err := l.db.ExecContext(ctx, stmt.String()); err != nil {
			return fmt.Errorf("init postgres maintenance lease: %w", err)
		}
	}
	l.inited = true
	return nil
}

func (l *pgMaintenanceLease) acquire(ctx context.Context, ttl time.Duration) (bool, error) {
	if err := l.ensureInit(ctx); err != nil {
		return false, err
	}
	ms := max(ttl.Milliseconds(), 1)
	pgUpdate := sqlb.Fmt(
		"UPDATE ducklake_maintenance_lease SET owner = %s, until_ms = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT + %s WHERE id = 1 AND (owner = '' OR owner = %s OR (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT >= until_ms)",
		sqlb.Str(l.nodeID), sqlb.Int(ms), sqlb.Str(l.nodeID),
	)
	call := sqlb.Fmt("CALL postgres_execute(%s, %s)", sqlb.Str(metadataDB), sqlb.Str(pgUpdate.String()))
	if _, err := l.db.ExecContext(ctx, call.String()); err != nil {
		return false, err
	}
	var owner string
	sel := sqlb.Fmt("SELECT owner FROM %s.ducklake_maintenance_lease WHERE id = 1", sqlb.Ident(metadataDB))
	if err := l.db.QueryRowContext(ctx, sel.String()).Scan(&owner); err != nil {
		return false, err
	}
	return owner == l.nodeID, nil
}

func (l *pgMaintenanceLease) release(ctx context.Context) error {
	l.mu.Lock()
	inited := l.inited
	l.mu.Unlock()
	if !inited {
		return nil
	}
	pgClear := sqlb.Fmt("UPDATE ducklake_maintenance_lease SET owner = '', until_ms = 0 WHERE id = 1 AND owner = %s", sqlb.Str(l.nodeID))
	call := sqlb.Fmt("CALL postgres_execute(%s, %s)", sqlb.Str(metadataDB), sqlb.Str(pgClear.String()))
	_, err := l.db.ExecContext(ctx, call.String())
	return err
}

// EnableRedisMaintenanceLease coordinates compaction leadership through Valkey
// so multiple split nodes with the compact role elect a single active leader.
func (s *Store) EnableRedisMaintenanceLease(c redis.UniversalClient) {
	s.maintMu.Lock()
	s.maintLease = &redisMaintenanceLease{c: c, nodeID: s.leaseNodeID}
	s.maintMu.Unlock()
}

func (s *Store) getMaintLease() maintenanceLease {
	s.maintMu.Lock()
	defer s.maintMu.Unlock()
	return s.maintLease
}

func (s *Store) releaseMaintLease(ctx context.Context) {
	if l := s.getMaintLease(); l != nil {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_ = l.release(rctx)
		cancel()
	}
}

// TryRunMaintenance runs fn if this store holds (or acquires) the cluster
// maintenance lease, renewing it in the background while fn executes and
// holding it for holdAfter afterwards so sibling nodes do not immediately
// repeat the same pass. Standalone stores without a shared lease always run fn.
func (s *Store) TryRunMaintenance(ctx context.Context, holdAfter time.Duration, fn func(context.Context) error) (bool, error) {
	lease := s.getMaintLease()
	if lease == nil {
		return true, fn(ctx)
	}
	ok, err := lease.acquire(ctx, maintRunLeaseTTL)
	if err != nil || !ok {
		return false, err
	}
	mctx, cancel := context.WithCancel(ctx)
	stopRenew := make(chan struct{})
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		t := time.NewTicker(maintRenewInterval)
		defer t.Stop()
		for {
			select {
			case <-stopRenew:
				return
			case <-mctx.Done():
				return
			case <-t.C:
				rok, rerr := lease.acquire(mctx, maintRunLeaseTTL)
				if rerr == nil && !rok {
					cancel()
					return
				}
			}
		}
	}()
	ferr := fn(mctx)
	close(stopRenew)
	<-renewDone
	cancel()
	if ferr == nil && holdAfter > 0 && ctx.Err() == nil {
		_, _ = lease.acquire(ctx, max(maintRunLeaseTTL, holdAfter))
	}
	return true, ferr
}
