package store

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestLateMarkBackends(t *testing.T) {
	mr := miniredis.RunT(t)
	for name, b := range map[string]lateBackend{
		"local": &localMarks{series: map[uint64]int64{}},
		"redis": &redisMarks{redis.NewClient(&redis.Options{Addr: mr.Addr()})},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s0, err := b.seq(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if stale, _ := b.since(ctx, []uint64{1, 2}, s0); stale {
				t.Fatal("stale before any mark")
			}
			if err := b.mark(ctx, []uint64{1, 1, 1 << 63}); err != nil {
				t.Fatal(err)
			}
			s1, _ := b.seq(ctx)
			if s1 <= s0 {
				t.Fatalf("seq did not advance: %d -> %d", s0, s1)
			}
			if stale, _ := b.since(ctx, []uint64{2}, s0); stale {
				t.Fatal("unmarked series reported stale")
			}
			if stale, _ := b.since(ctx, []uint64{2, 1 << 63}, s0); !stale {
				t.Fatal("marked series not reported stale")
			}
			if stale, _ := b.since(ctx, []uint64{1, 1 << 63}, s1); stale {
				t.Fatal("stale against the sequence read after the mark")
			}
			if err := b.invalidateAll(ctx); err != nil {
				t.Fatal(err)
			}
			if stale, _ := b.since(ctx, nil, s1); !stale {
				t.Fatal("invalidate-all not seen")
			}
		})
	}
}

// A restarted Redis (counter gone) must not let a sequence read before the
// restart vouch for an entry against marks taken after it.
func TestRedisMarksSurviveRestart(t *testing.T) {
	mr := miniredis.RunT(t)
	b := &redisMarks{redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	ctx := context.Background()
	for range 5 {
		b.mark(ctx, []uint64{9})
	}
	old, _ := b.seq(ctx)
	mr.FlushAll() // what a restart without persistence leaves
	if err := b.mark(ctx, []uint64{7}); err != nil {
		t.Fatal(err)
	}
	if stale, _ := b.since(ctx, []uint64{7}, old); !stale {
		t.Fatal("mark after the restart not newer than a sequence read before it")
	}
}

// Marks Redis refused are retried in the background and go out once it is
// back, without waiting for a query or a flush.
func TestPendingLateMarksRetried(t *testing.T) {
	mr := miniredis.RunT(t)
	s := openTestStore(t)
	s.EnableRedisLateMarks(time.Minute, redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	old := time.Now().Add(-time.Hour).UnixMilli()
	b := Batch{SampleTenant: "t1", Bytes: 40, Samples: []MetricPoint{{SeriesID: 42, T: old, V: 1}}}
	if err := s.Append(SignalMetrics, &b); err != nil {
		t.Fatal(err)
	}
	mr.Close()
	if err := s.publishLate(t.Context()); err == nil {
		t.Fatal("publish without Redis succeeded")
	}
	if n := s.LateMarksPending(); n != 1 {
		t.Fatalf("pending marks = %d, want 1", n)
	}
	if err := mr.Restart(); err != nil {
		t.Fatal(err)
	}
	s.retryLate()
	if n := s.LateMarksPending(); n != 0 {
		t.Fatalf("pending marks after retry = %d, want 0", n)
	}
	if !mr.Exists(redisSeriesKey) {
		t.Fatal("retry did not write the mark to Redis")
	}
}
