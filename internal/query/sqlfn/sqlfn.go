// Package sqlfn registers the SQL macros and Go UDFs used by generated
// PromQL/LogQL SQL. Math functions run in Go so NaN/Inf/domain behaviour
// matches Prometheus exactly.
package sqlfn

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/prometheus/prometheus/promql"
)

// Macros operate on canonical label maps (MAP(VARCHAR,VARCHAR), sorted by key).
var Macros = []string{
	`CREATE OR REPLACE MACRO prom_get(m, k) AS coalesce(m[k], '')`,
	`CREATE OR REPLACE MACRO prom_keep(m, ks) AS map_from_entries(list_filter(map_entries(m), lambda e: list_contains(ks, e.key)))`,
	`CREATE OR REPLACE MACRO prom_drop(m, ks) AS map_from_entries(list_filter(map_entries(m), lambda e: NOT list_contains(ks, e.key)))`,
	`CREATE OR REPLACE MACRO prom_set(m, k, v) AS map_from_entries(list_sort(
		list_filter(map_entries(m), lambda e: e.key <> k) ||
		CASE WHEN v IS NULL OR v = '' THEN list_filter([{'key': k, 'value': ''}], lambda e: false) ELSE [{'key': k, 'value': v}] END))`,
	`CREATE OR REPLACE MACRO prom_empty() AS map_from_entries(list_filter([{'key': '', 'value': ''}], lambda e: false))`,
	// Comparisons with Go semantics: NaN never compares equal/ordered.
	`CREATE OR REPLACE MACRO prom_eq(a, b) AS (a = b AND NOT isnan(a) AND NOT isnan(b))`,
	`CREATE OR REPLACE MACRO prom_ne(a, b) AS NOT (a = b AND NOT isnan(a) AND NOT isnan(b))`,
	`CREATE OR REPLACE MACRO prom_gt(a, b) AS (a > b AND NOT isnan(a) AND NOT isnan(b))`,
	`CREATE OR REPLACE MACRO prom_ge(a, b) AS (a >= b AND NOT isnan(a) AND NOT isnan(b))`,
	`CREATE OR REPLACE MACRO prom_lt(a, b) AS (a < b AND NOT isnan(a) AND NOT isnan(b))`,
	`CREATE OR REPLACE MACRO prom_le(a, b) AS (a <= b AND NOT isnan(a) AND NOT isnan(b))`,
}

type udf struct {
	in   []duckdb.Type
	list []bool // input i is a LIST of in[i]
	out  duckdb.Type
	fn   func(args []driver.Value) (any, error)
}

func (u *udf) Config() duckdb.ScalarFuncConfig {
	ins := make([]duckdb.TypeInfo, 0, len(u.in))
	for i, t := range u.in {
		ti, _ := duckdb.NewTypeInfo(t)
		if i < len(u.list) && u.list[i] {
			ti, _ = duckdb.NewListInfo(ti)
		}
		ins = append(ins, ti)
	}
	out, _ := duckdb.NewTypeInfo(u.out)
	return duckdb.ScalarFuncConfig{InputTypeInfos: ins, ResultTypeInfo: out}
}

func (u *udf) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowExecutor: u.fn}
}

func f1(fn func(float64) float64) *udf {
	return &udf{in: []duckdb.Type{duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE, fn: func(a []driver.Value) (any, error) {
		return fn(a[0].(float64)), nil
	}}
}

func f3(fn func(a, b, c float64) float64) *udf {
	return &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) { return fn(a[0].(float64), a[1].(float64), a[2].(float64)), nil },
	}
}

func timePart(fn func(time.Time) float64) func(float64) float64 {
	return func(v float64) float64 {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return math.NaN()
		}
		return fn(time.Unix(int64(v), 0).UTC())
	}
}

// MathFuncs maps PromQL function names to UDF names.
var MathFuncs = map[string]string{}

func udfs() map[string]*udf {
	m := map[string]*udf{
		"abs": f1(math.Abs), "ceil": f1(math.Ceil), "floor": f1(math.Floor), "exp": f1(math.Exp),
		"sqrt": f1(math.Sqrt), "ln": f1(math.Log), "log2": f1(math.Log2), "log10": f1(math.Log10),
		"sin": f1(math.Sin), "cos": f1(math.Cos), "tan": f1(math.Tan), "asin": f1(math.Asin), "acos": f1(math.Acos),
		"atan": f1(math.Atan), "sinh": f1(math.Sinh), "cosh": f1(math.Cosh), "tanh": f1(math.Tanh),
		"asinh": f1(math.Asinh), "acosh": f1(math.Acosh), "atanh": f1(math.Atanh),
		"deg": f1(func(v float64) float64 { return v * 180 / math.Pi }),
		"rad": f1(func(v float64) float64 { return v * math.Pi / 180 }),
		"sgn": f1(func(v float64) float64 {
			switch {
			case v < 0:
				return -1
			case v > 0:
				return 1
			}
			return v
		}),
		"day_of_month": f1(timePart(func(t time.Time) float64 { return float64(t.Day()) })),
		"day_of_week":  f1(timePart(func(t time.Time) float64 { return float64(t.Weekday()) })),
		"day_of_year":  f1(timePart(func(t time.Time) float64 { return float64(t.YearDay()) })),
		"days_in_month": f1(timePart(func(t time.Time) float64 {
			return float64(32 - time.Date(t.Year(), t.Month(), 32, 0, 0, 0, 0, time.UTC).Day())
		})),
		"hour":   f1(timePart(func(t time.Time) float64 { return float64(t.Hour()) })),
		"minute": f1(timePart(func(t time.Time) float64 { return float64(t.Minute()) })),
		"month":  f1(timePart(func(t time.Time) float64 { return float64(t.Month()) })),
		"year":   f1(timePart(func(t time.Time) float64 { return float64(t.Year()) })),
	}
	for k := range m {
		MathFuncs[k] = "prom_" + k
	}
	m["round"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) {
			inv := 1.0 / a[1].(float64)
			return math.Floor(a[0].(float64)*inv+0.5) / inv, nil
		},
	}
	m["clamp"] = f3(func(v, lo, hi float64) float64 { return math.Max(lo, math.Min(hi, v)) })
	m["clamp_min"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) { return math.Max(a[1].(float64), a[0].(float64)), nil },
	}
	m["clamp_max"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) { return math.Min(a[1].(float64), a[0].(float64)), nil },
	}
	m["pow"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) { return math.Pow(a[0].(float64), a[1].(float64)), nil },
	}
	m["mod"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) { return math.Mod(a[0].(float64), a[1].(float64)), nil },
	}
	m["atan2"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) { return math.Atan2(a[0].(float64), a[1].(float64)), nil },
	}
	m["fmt"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_DOUBLE}, out: duckdb.TYPE_VARCHAR,
		fn: func(a []driver.Value) (any, error) { return strconv.FormatFloat(a[0].(float64), 'f', -1, 64), nil },
	}
	m["parse_float"] = &udf{
		in: []duckdb.Type{duckdb.TYPE_VARCHAR}, out: duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) {
			f, err := strconv.ParseFloat(a[0].(string), 64)
			if err != nil {
				return nil, nil //nolint:nilerr // text that is no number is SQL NULL
			}
			return f, nil
		},
	}
	m["bucket_fraction"] = &udf{
		in:   []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_DOUBLE, duckdb.TYPE_VARCHAR, duckdb.TYPE_DOUBLE},
		list: []bool{false, false, true, true},
		out:  duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) {
			bs := classicBuckets(a[2], a[3])
			if len(bs) == 0 {
				return nil, nil
			}
			return promql.BucketFraction(a[0].(float64), a[1].(float64), bs), nil
		},
	}
	m["bucket_quantile"] = &udf{
		in:   []duckdb.Type{duckdb.TYPE_DOUBLE, duckdb.TYPE_VARCHAR, duckdb.TYPE_DOUBLE},
		list: []bool{false, true, true},
		out:  duckdb.TYPE_DOUBLE,
		fn: func(a []driver.Value) (any, error) {
			q := a[0].(float64)
			bs := classicBuckets(a[1], a[2])
			if len(bs) == 0 {
				return nil, nil
			}
			v, _, _, _, _, _ := promql.BucketQuantile(q, bs)
			return v, nil
		},
	}
	return m
}

// classicBuckets pairs parallel le / count lists, skipping unparsable bounds.
func classicBuckets(lesArg, countsArg driver.Value) promql.Buckets {
	les, _ := lesArg.([]any)
	counts, _ := countsArg.([]any)
	var bs promql.Buckets
	for i := range les {
		s, _ := les[i].(string)
		ub, err := strconv.ParseFloat(s, 64)
		if err != nil || i >= len(counts) {
			continue
		}
		c, _ := counts[i].(float64)
		bs = append(bs, promql.Bucket{UpperBound: ub, Count: c})
	}
	return bs
}

// Register installs macros and UDFs into the DuckDB instance.
func Register(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	for name, u := range udfs() {
		if err := duckdb.RegisterScalarUDF(conn, "prom_"+name, u); err != nil {
			return fmt.Errorf("register prom_%s: %w", name, err)
		}
	}
	if err := duckdb.RegisterScalarUDF(conn, "prom_range", rangeUDF{}); err != nil {
		return fmt.Errorf("register prom_range: %w", err)
	}
	for _, m := range Macros {
		if _, err := conn.ExecContext(ctx, m); err != nil {
			return fmt.Errorf("macro: %w\n%s", err, m)
		}
	}
	return nil
}
