package store_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

func count(t *testing.T, s *store.Store, tbl *store.Table) int {
	t.Helper()
	ctx := context.Background()
	sn, err := s.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sn.Release()
	var n int
	if err := s.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+sn.From(ctx, tbl).String()+" WHERE tenant_id = 't1'").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Race independent writers with a rotation. An ACK must include the whole
// request, and each acknowledged row must survive rotation exactly once.
func TestConcurrentAcknowledgedBatches(t *testing.T) {
	s := testutil.Store(t, nil)
	ctx := t.Context()
	ls := model.Labels{{Name: "__name__", Value: "batched"}}
	now := time.Now().UTC()
	var series store.Batch
	series.Add(store.MetricsSeries, store.SeriesRow("t1", store.Day(now), ls.Hash(), "batched", ls))
	if err := s.Append(store.SignalMetrics, &series); err != nil {
		t.Fatal(err)
	}
	const writers, requests = 12, 14
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			<-start
			for i := range requests {
				b := store.Batch{SampleTenant: "t1", Bytes: 40, Samples: []store.MetricPoint{{SeriesID: ls.Hash(), T: now.UnixMilli() + int64(w*requests+i), V: float64(w), Stale: i == 0}}}
				if err := s.Append(store.SignalMetrics, &b); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		<-start
		for range 3 {
			if err := s.Flush(ctx); err != nil {
				t.Error(err)
				return
			}
		}
	})
	close(start)
	wg.Wait()
	sn, err := s.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var n, unique, nonStale int
	err = s.DB.QueryRowContext(ctx, "SELECT count(*), count(DISTINCT ts), count(value) FROM "+sn.From(ctx, store.MetricsSamples).String()).Scan(&n, &unique, &nonStale)
	sn.Release()
	if err != nil || n != writers*requests || unique != n || nonStale != n-writers {
		t.Fatalf("rows %d, unique %d, valid %d: %v", n, unique, nonStale, err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(store.SignalMetrics, &series); !errors.Is(err, store.ErrClosed) {
		t.Fatalf("append after close: %v", err)
	}
}

func TestHotAndFlush(t *testing.T) {
	s := testutil.Store(t, nil)
	ctx := context.Background()
	now := time.Now()
	add := func(n int) {
		var b store.Batch
		ls := model.Labels{{Name: "__name__", Value: "up"}, {Name: "job", Value: "a"}}
		for i := 0; i < n; i++ {
			b.Add(store.MetricsSamples, store.SampleRow("t1", ls.Hash(), now.UnixMilli()+int64(i), 1, false))
		}
		b.Add(store.MetricsSeries, store.SeriesRow("t1", store.Day(now), ls.Hash(), "up", ls))
		if err := s.Append(store.SignalMetrics, &b); err != nil {
			t.Fatal(err)
		}
	}
	add(10)
	if n := count(t, s, store.MetricsSamples); n != 10 {
		t.Fatalf("hot count = %d", n)
	}
	// A snapshot taken before the flush must still see each row exactly once.
	old, _ := s.Acquire(ctx)
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	s.DB.QueryRow("SELECT count(*) FROM " + old.From(t.Context(), store.MetricsSamples).String()).Scan(&n)
	if n != 10 {
		t.Fatalf("old snapshot count = %d", n)
	}
	old.Release()
	add(5)
	if n := count(t, s, store.MetricsSamples); n != 15 {
		t.Fatalf("after flush count = %d", n)
	}
	// Concurrent appends, flushes and reads never double count.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			add(7)
		}
		close(stop)
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if err := s.Flush(ctx); err != nil {
					t.Error(err)
					return
				}
			}
		}
	}()
	wg.Wait()
	if n := count(t, s, store.MetricsSamples); n != 15+140 {
		t.Fatalf("final count = %d", n)
	}
	var m map[string]string
	_ = m
	var lbl string
	sn, _ := s.Acquire(ctx)
	s.DB.QueryRow("SELECT labels['job'] FROM " + sn.From(ctx, store.MetricsSeries).String() + " LIMIT 1").Scan(&lbl)
	sn.Release()
	if lbl != "a" {
		t.Fatalf("label = %q", lbl)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyRetention(ctx, now.Add(1000*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, store.MetricsSamples); n != 0 {
		t.Fatalf("after retention = %d", n)
	}
	if err := s.Compact(ctx, now.Add(1000*time.Hour)); err != nil {
		t.Fatal(err)
	}
	st, err := s.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println(st)
}
