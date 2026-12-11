package store

import (
	"testing"
	"time"
)

func BenchmarkMarkLate(b *testing.B) {
	const (
		nSamples = 1000
		nSeries  = 100
	)
	now := time.Now().UnixMilli()
	lateTs := now - (2 * time.Minute).Milliseconds()
	onTimeTs := now

	makeBatch := func(latePct int) *Batch {
		samples := make([]MetricPoint, nSamples)
		for i := range samples {
			ts := onTimeTs
			if (i % 100) < latePct {
				ts = lateTs
			}
			samples[i] = MetricPoint{
				SeriesID: uint64(i%nSeries + 1),
				T:        ts,
				V:        float64(i),
			}
		}
		return &Batch{Samples: samples}
	}

	cases := []struct {
		name    string
		latePct int
	}{
		{name: "Local/all_late", latePct: 100},
		{name: "Local/on_time", latePct: 0},
		{name: "Local/mixed", latePct: 10},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			s := &Store{}
			s.EnableLateMarks(time.Minute)
			batch := makeBatch(tc.latePct)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := s.markLate(batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
