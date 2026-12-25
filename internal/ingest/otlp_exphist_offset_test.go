package ingest

import (
	"math"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric"
)

// The bucket offset comes from the client. At the edge of int32 the index
// arithmetic must not wrap: that asked for a slice of negative length, and a
// panic in the gRPC receiver ends the process.
func TestExpHistogramExtremeOffsets(t *testing.T) {
	for _, off := range []int32{math.MinInt32, math.MinInt32 + 100, math.MaxInt32 - 100, math.MaxInt32} {
		dp := pmetric.NewExponentialHistogramDataPoint()
		dp.SetScale(5)
		dp.SetCount(200)
		dp.Positive().SetOffset(off)
		for range 200 {
			dp.Positive().BucketCounts().Append(1)
		}
		out := ExpToClassic(dp, 160)
		if last := out[len(out)-1]; last.Le != "+Inf" || last.Count != 200 {
			t.Errorf("offset %d: last bucket %+v, want +Inf with 200", off, last)
		}
		_, _ = ExpToNative(dp) // an error is fine, a panic is not
	}
}

func FuzzExpHistogram(f *testing.F) {
	f.Add(int32(5), int32(math.MaxInt32), int32(0), uint16(200), uint64(1), 0.0)
	f.Add(int32(20), int32(-3), int32(math.MinInt32), uint16(3), uint64(math.MaxUint64), 1.5)
	f.Fuzz(func(_ *testing.T, scale, posOff, negOff int32, n uint16, count uint64, zero float64) {
		dp := pmetric.NewExponentialHistogramDataPoint()
		dp.SetScale(scale)
		dp.SetCount(count)
		dp.SetZeroThreshold(zero)
		dp.Positive().SetOffset(posOff)
		dp.Negative().SetOffset(negOff)
		for i := range int(n % 1024) {
			dp.Positive().BucketCounts().Append(count >> (i % 64))
			dp.Negative().BucketCounts().Append(uint64(i % 3))
		}
		ExpToClassic(dp, 160)
		_, _ = ExpToNative(dp)
	})
}
