// Package testutil: the deterministic PromQL differential dataset used by
// internal/query/promql's differential test against the Prometheus engine.
package testutil

import (
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"time"

	"github.com/novirmor/obsd/internal/ingest"
	"github.com/novirmor/obsd/internal/model"
)

// PromT0 is the dataset start (2026-01-01T00:00:00Z).
var PromT0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// PromDataDuration is how long the generated data runs.
const PromDataDuration = 2 * time.Hour

// GenSeries is one generated series with its samples.
type GenSeries struct {
	Ls  model.Labels
	Pts []ingest.Sample
}

// GenPromData builds a deterministic synthetic dataset exercising counters with
// resets, gauges, NaN values, histograms, jittered timestamps, series that
// start/stop mid-range and explicit staleness markers. Same seed as the
// historical in-test copy (rand(42)).
func GenPromData() []GenSeries {
	rng := rand.New(rand.NewSource(42))
	var out []GenSeries
	add := func(ls model.Labels, fn func(i int, t int64) (float64, bool, bool), from, to time.Duration, jitter bool) {
		g := GenSeries{Ls: ls.Normalize()}
		i := 0
		for d := from; d < to; d += 15 * time.Second {
			t := PromT0.Add(d).UnixMilli()
			if jitter {
				t += rng.Int63n(2000) - 1000
			}
			v, ok, stale := fn(i, t)
			i++
			if !ok {
				continue
			}
			g.Pts = append(g.Pts, ingest.Sample{T: t, V: v, Stale: stale})
		}
		out = append(out, g)
	}
	for _, job := range []string{"api", "worker"} {
		for inst := 0; inst < 3; inst++ {
			instance := fmt.Sprintf("host-%d:9100", inst)
			for _, method := range []string{"GET", "POST"} {
				for _, status := range []string{"200", "500"} {
					c := 0.0
					rate := rng.Float64()*10 + 1
					add(model.Labels{{Name: "__name__", Value: "demo_requests_total"}, {Name: "job", Value: job}, {Name: "instance", Value: instance}, {Name: "method", Value: method}, {Name: "status", Value: status}},
						func(i int, _ int64) (float64, bool, bool) {
							if i > 0 && i%137 == 0 {
								c = 0 // counter reset
							}
							c += rng.Float64() * rate
							return math.Round(c*1000) / 1000, true, false
						}, 0, PromDataDuration, inst == 1)
				}
			}
			for _, mode := range []string{"user", "system", "idle"} {
				g := rng.Float64() * 100
				add(model.Labels{{Name: "__name__", Value: "demo_cpu_usage"}, {Name: "job", Value: job}, {Name: "instance", Value: instance}, {Name: "mode", Value: mode}},
					func(int, int64) (float64, bool, bool) {
						g += rng.NormFloat64()
						return math.Round(g*100) / 100, true, false
					}, 0, PromDataDuration, false)
			}
			// Histogram.
			bounds := []string{"0.05", "0.1", "0.25", "0.5", "1", "2.5", "+Inf"}
			counts := make([]float64, len(bounds))
			sum := 0.0
			var bucketFns []func(int, int64) (float64, bool, bool)
			step := -1
			advance := func(i int) {
				if i == step {
					return
				}
				step = i
				n := rng.Intn(20)
				for k := 0; k < n; k++ {
					obs := rng.ExpFloat64() * 0.4
					sum += obs
					for b, s := range bounds {
						ub := math.Inf(1)
						if s != "+Inf" {
							ub, _ = strconv.ParseFloat(s, 64) // bounds are constants above
						}
						if obs <= ub {
							counts[b]++
						}
					}
				}
			}
			for b := range bounds {
				b := b
				bucketFns = append(bucketFns, func(i int, _ int64) (float64, bool, bool) { advance(i); return counts[b], true, false })
				add(model.Labels{{Name: "__name__", Value: "demo_latency_seconds_bucket"}, {Name: "job", Value: job}, {Name: "instance", Value: instance}, {Name: "le", Value: bounds[b]}}, bucketFns[b], 0, PromDataDuration, false)
			}
			add(model.Labels{{Name: "__name__", Value: "demo_latency_seconds_sum"}, {Name: "job", Value: job}, {Name: "instance", Value: instance}},
				func(i int, _ int64) (float64, bool, bool) { advance(i); return sum, true, false }, 0, PromDataDuration, false)
			add(model.Labels{{Name: "__name__", Value: "demo_latency_seconds_count"}, {Name: "job", Value: job}, {Name: "instance", Value: instance}},
				func(i int, _ int64) (float64, bool, bool) { advance(i); return counts[len(counts)-1], true, false }, 0, PromDataDuration, false)
			// Gauge with NaNs and a gap.
			add(model.Labels{{Name: "__name__", Value: "demo_temperature"}, {Name: "job", Value: job}, {Name: "instance", Value: instance}},
				func(i int, _ int64) (float64, bool, bool) {
					if i%23 == 5 {
						return math.NaN(), true, false
					}
					if i > 200 && i < 260 {
						return 0, false, false // gap longer than lookback
					}
					return 20 + float64(i%40) - float64(inst), true, false
				}, 0, PromDataDuration, false)
		}
		// Series that start and end mid-range; one ends with a stale marker.
		add(model.Labels{{Name: "__name__", Value: "demo_items"}, {Name: "job", Value: job}, {Name: "kind", Value: "a"}},
			func(i int, _ int64) (float64, bool, bool) { return float64(i * 2), true, false }, 20*time.Minute, 70*time.Minute, false)
		add(model.Labels{{Name: "__name__", Value: "demo_items"}, {Name: "job", Value: job}, {Name: "kind", Value: "b"}},
			func(i int, t int64) (float64, bool, bool) {
				if t >= PromT0.Add(90*time.Minute).UnixMilli()-15000 {
					return 0, true, true
				}
				return float64(100 - i), true, false
			}, 30*time.Minute, 90*time.Minute, false)
	}
	add(model.Labels{{Name: "__name__", Value: "demo_info"}, {Name: "job", Value: "api"}, {Name: "version", Value: "1.2.3"}, {Name: "instance", Value: "host-0:9100"}},
		func(int, int64) (float64, bool, bool) { return 1, true, false }, 0, PromDataDuration, false)
	return out
}

// PromQueries are the differential queries run against both engines.
var PromQueries = []string{
	// selectors
	`demo_cpu_usage`, `demo_cpu_usage{mode="idle"}`, `demo_cpu_usage{mode!="idle",job=~"a.*"}`,
	`demo_cpu_usage{mode=~"user|system"}`, `{__name__=~"demo_cpu.*", mode!~"i.*"}`, `demo_temperature`,
	`demo_items`, `demo_cpu_usage offset 10m`, `demo_cpu_usage offset -5m`, `demo_cpu_usage @ 1767229200`,
	`demo_requests_total{status=""}`, `demo_requests_total{nonexistent=""}`, `nonexistent_metric`,
	// range functions
	`rate(demo_requests_total[5m])`, `rate(demo_requests_total[1m])`, `rate(demo_requests_total[10m] offset 3m)`,
	`increase(demo_requests_total[5m])`, `irate(demo_requests_total[5m])`, `idelta(demo_cpu_usage[5m])`,
	`delta(demo_cpu_usage[5m])`, `deriv(demo_cpu_usage[10m])`, `predict_linear(demo_cpu_usage[10m], 600)`,
	`changes(demo_cpu_usage[5m])`, `resets(demo_requests_total[30m])`,
	`avg_over_time(demo_cpu_usage[5m])`, `sum_over_time(demo_cpu_usage[5m])`, `count_over_time(demo_cpu_usage[5m])`,
	`min_over_time(demo_temperature[5m])`, `max_over_time(demo_temperature[5m])`, `last_over_time(demo_items[5m])`,
	`present_over_time(demo_items[5m])`, `stddev_over_time(demo_cpu_usage[5m])`, `stdvar_over_time(demo_cpu_usage[5m])`,
	`quantile_over_time(0.9, demo_cpu_usage[10m])`, `quantile_over_time(1.5, demo_cpu_usage[10m])`,
	`absent_over_time(demo_items{kind="a"}[5m])`, `absent_over_time(nonexistent{job="x"}[5m])`,
	`rate(demo_requests_total[5m] @ 1767229200)`, `max_over_time(demo_temperature[5m] @ end())`,
	// aggregations
	`sum(demo_cpu_usage)`, `sum by (job) (demo_cpu_usage)`, `sum without (instance) (demo_cpu_usage)`,
	`avg by (mode) (demo_cpu_usage)`, `min by (job) (demo_temperature)`, `max(demo_temperature)`,
	`count by (job) (demo_cpu_usage)`, `group by (job) (demo_cpu_usage)`, `stddev by (job) (demo_cpu_usage)`,
	`stdvar(demo_cpu_usage)`, `quantile(0.5, demo_cpu_usage)`, `quantile by (job) (0.95, demo_cpu_usage)`,
	`topk(3, demo_cpu_usage)`, `bottomk by (job) (2, demo_cpu_usage)`, `topk(2, demo_temperature > 0)`,
	`count_values("value", demo_items)`, `count_values by (job) ("v", round(demo_cpu_usage))`,
	`sum by (job, status) (rate(demo_requests_total[5m]))`, `sum(rate(demo_requests_total[5m])) by (method)`,
	`sum by (__name__) (demo_cpu_usage)`,
	// binary operators
	`demo_cpu_usage * 2`, `2 * demo_cpu_usage`, `demo_cpu_usage / 0`, `-demo_cpu_usage`, `demo_cpu_usage % 7`,
	`demo_cpu_usage ^ 2`, `demo_cpu_usage > 50`, `50 < demo_cpu_usage`, `demo_cpu_usage > bool 50`,
	`demo_temperature == bool demo_temperature`, `demo_temperature != demo_temperature`,
	`demo_cpu_usage{mode="user"} + on(job, instance) demo_cpu_usage{mode="system"}`,
	`demo_cpu_usage{mode="user"} / ignoring(mode) demo_cpu_usage{mode="idle"}`,
	`demo_cpu_usage / on(job, instance) group_left sum by (job, instance) (demo_cpu_usage)`,
	`sum by (job, instance) (demo_cpu_usage) / on(job, instance) group_right demo_cpu_usage`,
	`demo_cpu_usage * on(job, instance) group_left(version) demo_info`,
	`demo_cpu_usage > on(job, instance, mode) demo_cpu_usage offset 5m`,
	`demo_cpu_usage and demo_cpu_usage{mode="idle"}`, `demo_cpu_usage unless demo_cpu_usage{mode="idle"}`,
	`demo_items or demo_cpu_usage{mode="idle"}`, `demo_items{kind="a"} or on(job) demo_items{kind="b"}`,
	`demo_cpu_usage and on(job) demo_items`, `1 + 2 * 3`, `time() - 1767225600`, `vector(1) + demo_items`,
	`demo_cpu_usage atan2 demo_temperature`,
	// functions
	`abs(-demo_cpu_usage)`, `ceil(demo_cpu_usage)`, `floor(demo_cpu_usage)`, `round(demo_cpu_usage)`, `round(demo_cpu_usage, 5)`,
	`sqrt(demo_cpu_usage)`, `ln(demo_cpu_usage)`, `log2(demo_cpu_usage)`, `log10(demo_cpu_usage)`, `exp(demo_cpu_usage / 100)`,
	`sgn(demo_cpu_usage - 50)`, `clamp(demo_cpu_usage, 10, 60)`, `clamp(demo_cpu_usage, 60, 10)`, `clamp_min(demo_cpu_usage, 40)`,
	`clamp_max(demo_cpu_usage, 40)`, `sin(demo_cpu_usage)`, `deg(demo_cpu_usage)`, `rad(demo_cpu_usage)`, `asin(demo_cpu_usage)`,
	`timestamp(demo_cpu_usage)`, `timestamp(demo_items offset 1m)`, `timestamp(sum(demo_cpu_usage))`,
	`scalar(demo_items{kind="a",job="api"})`, `scalar(demo_cpu_usage)`, `vector(time())`, `time()`, `pi()`,
	`hour()`, `minute(vector(time()))`, `day_of_week()`, `days_in_month()`, `year(demo_cpu_usage * 1e7)`,
	`absent(nonexistent{job="x", env=~"y"})`, `absent(demo_cpu_usage)`, `absent(demo_items{kind="a"})`,
	`label_replace(demo_cpu_usage, "host", "$1", "instance", "(.*):.*")`,
	`label_replace(demo_cpu_usage, "mode", "", "mode", ".*")`, `label_replace(demo_cpu_usage, "m2", "${1}x$2", "mode", "(s)(.*)")`,
	`label_join(demo_cpu_usage, "jm", "-", "job", "mode")`,
	`histogram_quantile(0.9, rate(demo_latency_seconds_bucket[5m]))`,
	`histogram_quantile(0.5, sum by (le) (rate(demo_latency_seconds_bucket[5m])))`,
	`histogram_quantile(0.99, sum by (job, le) (rate(demo_latency_seconds_bucket[10m])))`,
	// histogram_fraction also reads classic buckets; the other native-histogram
	// functions ignore float samples and are empty on this dataset.
	`histogram_fraction(0, 0.2, rate(demo_latency_seconds_bucket[5m]))`,
	`histogram_fraction(-Inf, 0.5, sum by (le) (rate(demo_latency_seconds_bucket[5m])))`,
	`histogram_count(rate(demo_latency_seconds_bucket[5m]))`,
	`histogram_avg(demo_latency_seconds_bucket)`,
	`rate(demo_latency_seconds_sum[5m]) / rate(demo_latency_seconds_count[5m])`,
	`sort(demo_cpu_usage)`, `sort_desc(sum by (job) (demo_cpu_usage))`,
	// subqueries
	`max_over_time(rate(demo_requests_total[5m])[30m:1m])`, `avg_over_time(sum(demo_cpu_usage)[10m:])`,
	`rate(demo_requests_total[5m:30s])`, `min_over_time(demo_cpu_usage[10m:2m] offset 3m)`,
	`max_over_time(deriv(demo_cpu_usage[5m])[20m:5m])`,
}
