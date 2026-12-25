package store

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis late marks, shared by every ingester and querier of a deployment.
//
//	obsd:late:seq  counter, one step per marking batch or invalidation
//	obsd:late:all  seq of the last invalidate-all
//	obsd:late:s    hash, series id → seq of its last late write
//
// Marking runs as one script, so no reader can see the new sequence
// without the marks that belong to it. A missing counter (a fresh or
// restarted Redis) starts at the current time in microseconds, above any
// sequence read before: an entry stamped with an old value must not
// outlive marks taken after a restart. (Marks advance far slower than
// 10^6 per second.)

const (
	redisSeqKey    = "obsd:late:seq"
	redisAllKey    = "obsd:late:all"
	redisSeriesKey = "obsd:late:s"
	redisIDsPerOp  = 2000
)

var markScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('SET', KEYS[1], ARGV[2]) end
local s = redis.call('INCR', KEYS[1])
if redis.call('HLEN', KEYS[2]) + #ARGV > tonumber(ARGV[1]) then
  redis.call('DEL', KEYS[2])
  redis.call('SET', KEYS[3], s)
  return s
end
for i = 3, #ARGV do redis.call('HSET', KEYS[2], ARGV[i], s) end
return s`)

var invalidateScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('SET', KEYS[1], ARGV[1]) end
local s = redis.call('INCR', KEYS[1])
redis.call('SET', KEYS[2], s)
return s`)

type redisMarks struct{ c redis.UniversalClient }

// EnableRedisLateMarks turns marking on with a Redis backend, for split
// deployments where queriers cache results that ingesters' writes change.
func (s *Store) EnableRedisLateMarks(late time.Duration, c redis.UniversalClient) {
	s.late.backend = &redisMarks{c}
	s.late.deferred, s.late.pending = true, map[uint64]struct{}{}
	s.late.lateMs.Store(late.Milliseconds())
}

func (m *redisMarks) seq(ctx context.Context) (int64, error) {
	v, err := m.c.Get(ctx, redisSeqKey).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return v, err
}

func (m *redisMarks) since(ctx context.Context, ids []uint64, seq int64) (bool, error) {
	all, err := m.c.Get(ctx, redisAllKey).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return true, err
	}
	if all > seq {
		return true, nil
	}
	for len(ids) > 0 {
		n := min(len(ids), redisIDsPerOp)
		fields := make([]string, n)
		for i, id := range ids[:n] {
			fields[i] = strconv.FormatUint(id, 10)
		}
		ids = ids[n:]
		vals, err := m.c.HMGet(ctx, redisSeriesKey, fields...).Result()
		if err != nil {
			return true, err
		}
		for _, v := range vals {
			if s, ok := v.(string); ok {
				if n, err := strconv.ParseInt(s, 10, 64); err != nil || n > seq {
					return true, nil //nolint:nilerr // an unreadable mark counts as late
				}
			}
		}
	}
	return false, nil
}

func (m *redisMarks) mark(ctx context.Context, ids []uint64) error {
	ids = dedupe(ids)
	// One script per batch keeps sequence and marks together; very large
	// batches take one sequence step per chunk, each still atomic.
	for len(ids) > 0 {
		n := min(len(ids), redisIDsPerOp)
		args := make([]any, 0, n+2)
		args = append(args, lateMarksMax, time.Now().UnixMicro())
		for _, id := range ids[:n] {
			args = append(args, strconv.FormatUint(id, 10))
		}
		ids = ids[n:]
		if err := markScript.Run(ctx, m.c, []string{redisSeqKey, redisSeriesKey, redisAllKey}, args...).Err(); err != nil {
			return err
		}
	}
	return nil
}

func (m *redisMarks) invalidateAll(ctx context.Context) error {
	return invalidateScript.Run(ctx, m.c, []string{redisSeqKey, redisAllKey}, time.Now().UnixMicro()).Err()
}
