package ingest_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// BenchmarkCrossSignal measures whether the per-signal write pipes interfere
// inside the shared DuckDB instance: 4 writers of one signal (measured), with
// and without 4 writers of the other signal running in the background.
func BenchmarkCrossSignal(b *testing.B) {
	ls := model.Labels{{Name: "__name__", Value: "bench_requests_total"}, {Name: "job", Value: "obsbench"}, {Name: "instance", Value: "i0"}}
	id := ls.Hash()
	now := time.Now().UnixMilli()
	var metrics store.Batch
	for j := 0; j < 1000; j++ {
		metrics.Add(store.MetricsSamples, store.SampleRow("t1", id, now+int64(j), float64(j), false))
	}
	spans, _ := ingest.ConvertTraces("t1", benchTraces(100))
	type load struct {
		signal string
		batch  *store.Batch
		rows   int
	}
	m := load{store.SignalMetrics, &metrics, 1000}
	sp := load{store.SignalTraces, spans, 100}
	for _, c := range []struct {
		name       string
		fg, bg     load
		background bool
	}{
		{"metrics/alone", m, sp, false},
		{"metrics/with-spans", m, sp, true},
		{"spans/alone", sp, m, false},
		{"spans/with-metrics", sp, m, true},
	} {
		b.Run(c.name, func(b *testing.B) {
			s := testutil.Store(b, nil)
			stop := make(chan struct{})
			var wg sync.WaitGroup
			var bgRows atomic.Int64
			if c.background {
				for w := 0; w < 4; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							select {
							case <-stop:
								return
							default:
							}
							if err := s.Append(c.bg.signal, c.bg.batch); err != nil {
								b.Error(err)
								return
							}
							bgRows.Add(int64(c.bg.rows))
						}
					}()
				}
			}
			var rows atomic.Int64
			var left atomic.Int64
			left.Store(int64(b.N))
			var fg sync.WaitGroup
			b.ResetTimer()
			for w := 0; w < 4; w++ {
				fg.Add(1)
				go func() {
					defer fg.Done()
					for left.Add(-1) >= 0 {
						if err := s.Append(c.fg.signal, c.fg.batch); err != nil {
							b.Error(err)
							return
						}
						rows.Add(int64(c.fg.rows))
					}
				}()
			}
			fg.Wait()
			b.StopTimer()
			close(stop)
			wg.Wait()
			b.ReportMetric(float64(rows.Load())/b.Elapsed().Seconds(), "rows/s")
			b.ReportMetric(float64(bgRows.Load())/b.Elapsed().Seconds(), "bg-rows/s")
		})
	}
}
