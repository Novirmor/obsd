package sqlfn

import (
	"database/sql/driver"
	"math"
	"sort"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/prometheus/prometheus/util/kahansum"
)

// Point is one sample inside a range window.
type Point struct {
	T int64
	F float64
}

// RangeFuncs are evaluated in Go by prom_range(); they follow
// promql/functions.go for float samples.
var RangeFuncs = map[string]bool{
	"rate": true, "increase": true, "delta": true, "irate": true, "idelta": true,
	"changes": true, "resets": true, "deriv": true, "predict_linear": true,
	"quantile_over_time": true, "stddev_over_time": true, "stdvar_over_time": true,
}

func instantRate(pts []Point, isRate bool) (float64, bool) {
	n := len(pts)
	if n < 2 {
		return 0, false
	}
	last, prev := pts[n-1], pts[n-2]
	v := last.F - prev.F
	if isRate && last.F < prev.F {
		v = last.F
	}
	dt := last.T - prev.T
	if dt == 0 {
		return 0, false
	}
	if isRate {
		v /= float64(dt) / 1000
	}
	return v, true
}

func countChanges(pts []Point) (float64, bool) {
	if len(pts) == 0 {
		return 0, false
	}
	c := 0
	for i := 1; i < len(pts); i++ {
		cur, prev := pts[i].F, pts[i-1].F
		if cur != prev && !(math.IsNaN(cur) && math.IsNaN(prev)) {
			c++
		}
	}
	return float64(c), true
}

func countResets(pts []Point) (float64, bool) {
	if len(pts) == 0 {
		return 0, false
	}
	c := 0
	for i := 1; i < len(pts); i++ {
		if pts[i].F < pts[i-1].F {
			c++
		}
	}
	return float64(c), true
}

func evalStdDevVar(pts []Point, isStddev bool) (float64, bool) {
	if len(pts) == 0 {
		return 0, false
	}
	var count, mean, cMean, aux, cAux float64
	for _, p := range pts {
		count++
		delta := p.F - (mean + cMean)
		mean, cMean = kahansum.Inc(delta/count, mean, cMean)
		aux, cAux = kahansum.Inc(delta*(p.F-(mean+cMean)), aux, cAux)
	}
	v := (aux + cAux) / count
	if isStddev {
		v = math.Sqrt(v)
	}
	return v, true
}

// EvalRange computes a range function. ok=false means "no output sample".
// rs/re are the window bounds (rs exclusive), evt the evaluation timestamp.
func EvalRange(fn string, pts []Point, rs, re, evt int64, arg float64) (float64, bool) {
	n := len(pts)
	switch fn {
	case "rate", "increase", "delta":
		return extrapolatedRate(pts, rs, re, fn != "delta", fn == "rate")
	case "irate", "idelta":
		return instantRate(pts, fn == "irate")
	case "changes":
		return countChanges(pts)
	case "resets":
		return countResets(pts)
	case "deriv":
		if n < 2 {
			return 0, false
		}
		slope, _ := linearRegression(pts, pts[0].T)
		return slope, true
	case "predict_linear":
		if n < 2 {
			return 0, false
		}
		slope, intercept := linearRegression(pts, evt)
		return slope*arg + intercept, true
	case "quantile_over_time":
		if n == 0 {
			return 0, false
		}
		vals := make([]float64, n)
		for i, p := range pts {
			vals[i] = p.F
		}
		return quantile(arg, vals), true
	case "stddev_over_time", "stdvar_over_time":
		return evalStdDevVar(pts, fn == "stddev_over_time")
	}
	return 0, false
}

func extrapolatedRate(pts []Point, rangeStart, rangeEnd int64, isCounter, isRate bool) (float64, bool) {
	if len(pts) < 2 {
		return 0, false
	}
	nm1 := len(pts) - 1
	lastT := pts[nm1].T
	result := pts[nm1].F - pts[0].F
	if isCounter {
		for i := 1; i < len(pts); i++ {
			if pts[i].F < pts[i-1].F {
				result += pts[i-1].F
			}
		}
	}
	return Extrapolate(pts[0], lastT, nm1, result, rangeStart, rangeEnd, isCounter, isRate), true
}

// Extrapolate applies Prometheus boundary and zero extrapolation to a delta
// that already includes the counter resets strictly inside this window.
func Extrapolate(first Point, lastT int64, intervals int, result float64, rangeStart, rangeEnd int64, isCounter, isRate bool) float64 {
	firstT := first.T
	durationToStart := float64(firstT-rangeStart) / 1000
	durationToEnd := float64(rangeEnd-lastT) / 1000
	sampledInterval := float64(lastT-firstT) / 1000
	avg := sampledInterval / float64(intervals)
	threshold := avg * 1.1
	if durationToStart >= threshold {
		durationToStart = avg / 2
	}
	if isCounter {
		durationToZero := durationToStart
		if result > 0 && first.F >= 0 {
			durationToZero = sampledInterval * (first.F / result)
		}
		if durationToZero < durationToStart {
			durationToStart = durationToZero
		}
	}
	if durationToEnd >= threshold {
		durationToEnd = avg / 2
	}
	factor := 1.0
	if sampledInterval != 0 {
		factor = (sampledInterval + durationToStart + durationToEnd) / sampledInterval
	}
	if isRate {
		factor /= float64(rangeEnd-rangeStart) / 1000
	}
	return result * factor
}

func linearRegression(pts []Point, interceptTime int64) (slope, intercept float64) {
	var n, sumX, cX, sumY, cY, sumXY, cXY, sumX2, cX2 float64
	initY := pts[0].F
	constY := true
	for i, p := range pts {
		if constY && i > 0 && p.F != initY {
			constY = false
		}
		n++
		x := float64(p.T-interceptTime) / 1e3
		sumX, cX = kahansum.Inc(x, sumX, cX)
		sumY, cY = kahansum.Inc(p.F, sumY, cY)
		sumXY, cXY = kahansum.Inc(x*p.F, sumXY, cXY)
		sumX2, cX2 = kahansum.Inc(x*x, sumX2, cX2)
	}
	if constY {
		if math.IsInf(initY, 0) {
			return math.NaN(), math.NaN()
		}
		return 0, initY
	}
	sumX += cX
	sumY += cY
	sumXY += cXY
	sumX2 += cX2
	covXY := sumXY - sumX*sumY/n
	varX := sumX2 - sumX*sumX/n
	slope = covXY / varX
	intercept = sumY/n - slope*sumX/n
	return slope, intercept
}

// quantile matches promql's quantile() for a value slice.
func quantile(q float64, values []float64) float64 {
	if len(values) == 0 || math.IsNaN(q) {
		return math.NaN()
	}
	if q < 0 {
		return math.Inf(-1)
	}
	if q > 1 {
		return math.Inf(+1)
	}
	sort.Float64s(values)
	n := float64(len(values))
	rank := q * (n - 1)
	lowerIndex := math.Max(0, math.Floor(rank))
	upperIndex := math.Min(n-1, lowerIndex+1)
	weight := rank - math.Floor(rank)
	return values[int(lowerIndex)]*(1-weight) + values[int(upperIndex)]*weight
}

type rangeUDF struct{}

func (rangeUDF) Config() duckdb.ScalarFuncConfig {
	vc, _ := duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	bi, _ := duckdb.NewTypeInfo(duckdb.TYPE_BIGINT)
	db, _ := duckdb.NewTypeInfo(duckdb.TYPE_DOUBLE)
	bl, _ := duckdb.NewListInfo(bi)
	dl, _ := duckdb.NewListInfo(db)
	return duckdb.ScalarFuncConfig{
		InputTypeInfos: []duckdb.TypeInfo{vc, bl, dl, bi, bi, bi, db},
		ResultTypeInfo: db,
	}
}

func (rangeUDF) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowExecutor: func(a []driver.Value) (any, error) {
		fn, _ := a[0].(string)
		ts, _ := a[1].([]any)
		vs, _ := a[2].([]any)
		pts := make([]Point, 0, len(ts))
		for i := range ts {
			if i >= len(vs) || ts[i] == nil || vs[i] == nil {
				continue
			}
			pts = append(pts, Point{T: ts[i].(int64), F: vs[i].(float64)})
		}
		v, ok := EvalRange(fn, pts, a[3].(int64), a[4].(int64), a[5].(int64), a[6].(float64))
		if !ok {
			return nil, nil
		}
		return v, nil
	}}
}
