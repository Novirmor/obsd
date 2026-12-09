//go:build duckdb_arrow

package promql

import (
	"fmt"
	"testing"

	"github.com/novirmor/obsd/internal/model"
)

func BenchmarkRateSeriesIndex(b *testing.B) {
	const (
		nSeries = 2000
		nGroups = 20
		nSteps  = 60
		maxIDs  = 64 * 1024
	)
	labels := make([]model.Labels, nSeries)
	for i := range labels {
		g := i % nGroups
		labels[i] = model.Labels{
			{Name: "env", Value: fmt.Sprintf("prod-%d", g%4)},
			{Name: "service", Value: fmt.Sprintf("svc-%d", g)},
			{Name: "region", Value: "eu-central-1"},
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := &rateSeriesIndex{
			groups: make(map[string]*rateGroup, nGroups),
			byID:   make(map[uint64]*rateGroup, nSeries),
			ids:    make([]uint64, 0, nSeries),
		}
		for j := 0; j < nSeries; j++ {
			if !idx.addSeries(uint64(j+1), labels[j], nSteps, maxIDs) {
				b.Fatal("addSeries failed")
			}
		}
	}
}
