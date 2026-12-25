package store_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// Readers pin snapshots while flush commits run outside the store mutex and
// other writers commit to the lake concurrently. Each
// read must count every row acknowledged before Acquire and nothing more than
// was started by the end of the read: a double count of a committing generation
// exceeds the upper bound, a missed one falls below the lower bound.
func TestSnapshotsDuringFlushCommits(t *testing.T) {
	s := testutil.Store(t, nil)
	ctx := t.Context()
	ls := model.Labels{{Name: "__name__", Value: "race"}}
	now := time.Now().UTC()
	var series store.Batch
	series.Add(store.MetricsSeries, store.SeriesRow("t1", store.Day(now), ls.Hash(), "race", ls))
	if err := s.Append(store.SignalMetrics, &series); err != nil {
		t.Fatal(err)
	}
	var started, acked atomic.Int64 // started bounds what a reader can see
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(stop)
		for i := range 300 {
			b := store.Batch{SampleTenant: "t1", Bytes: 40, Samples: []store.MetricPoint{{SeriesID: ls.Hash(), T: now.UnixMilli() + int64(i), V: 1}}}
			started.Add(1)
			if err := s.Append(store.SignalMetrics, &b); err != nil {
				t.Error(err)
				return
			}
			acked.Add(1)
		}
	})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := s.Flush(ctx); err != nil {
				t.Error(err)
				return
			}
		}
	})
	// Unrelated lake commits (compaction, retention, a second process in split
	// mode) land between a flush commit and the flush's own snapshot lookup.
	if _, err := s.DB.ExecContext(ctx, "CREATE TABLE lake.zz_noise (x INTEGER)"); err != nil {
		t.Fatal(err)
	}
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := s.DB.ExecContext(ctx, "INSERT INTO lake.zz_noise VALUES (1)"); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				lo := acked.Load()
				sn, err := s.Acquire(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				var n int64
				err = s.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(ctx, store.MetricsSamples).String()).Scan(&n)
				sn.Release()
				hi := started.Load()
				if err != nil {
					t.Error(err)
					return
				}
				if n < lo || n > hi {
					t.Errorf("snapshot counted %d rows, acknowledged %d, started %d", n, lo, hi)
					return
				}
			}
		})
	}
	wg.Wait()
}
