package store_test

import (
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/model"
	"github.com/novirmor/obsd/internal/store"
	"github.com/novirmor/obsd/internal/testutil"
)

// BenchmarkAppend measures raw hot-buffer row throughput (1 writer), the
// floor for remote-write ingest. 500 rows per batch mirrors the bench profile.
func BenchmarkAppend(b *testing.B) {
	s := testutil.Store(b, nil)
	now := time.Now()
	ls := model.Labels{{Name: "__name__", Value: "bench_requests_total"}, {Name: "job", Value: "obsbench"}, {Name: "instance", Value: "i0"}, {Name: "series", Value: "s1"}}
	id := ls.Hash()
	const rowsPerBatch = 500
	b.ResetTimer()
	b.ReportAllocs()
	n := 0
	for i := 0; i < b.N; i++ {
		var batch store.Batch
		for j := 0; j < rowsPerBatch; j++ {
			batch.Add(store.MetricsSamples, store.SampleRow("t1", id, now.UnixMilli()+int64(j), float64(j), false))
		}
		if err := s.Append(store.SignalMetrics, &batch); err != nil {
			b.Fatal(err)
		}
		n += rowsPerBatch
	}
	b.StopTimer()
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "rows/s")
}

// BenchmarkAppendParallel measures the same with concurrent writers,
// exposing lock/appender contention.
func BenchmarkAppendParallel(b *testing.B) {
	s := testutil.Store(b, nil)
	now := time.Now()
	ls := model.Labels{{Name: "__name__", Value: "bench_requests_total"}, {Name: "job", Value: "obsbench"}, {Name: "instance", Value: "i0"}, {Name: "series", Value: "s1"}}
	id := ls.Hash()
	const rowsPerBatch = 500
	var rows int64
	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			var batch store.Batch
			for j := 0; j < rowsPerBatch; j++ {
				batch.Add(store.MetricsSamples, store.SampleRow("t1", id, now.UnixMilli()+int64(j), float64(j), false))
			}
			if err := s.Append(store.SignalMetrics, &batch); err != nil {
				b.Fatal(err)
			}
			rows += rowsPerBatch
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(rows)/b.Elapsed().Seconds(), "rows/s")
}
