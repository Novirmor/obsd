# Query languages and protocols

What obsd understands on the read side (PromQL, LogQL, the Jaeger API) and
how OTLP data is mapped. Conformance is measured against the real
upstream binaries: 661/661 on the official PromQL suite against
Prometheus 3.7, and 80/80 upstream fixtures.

## PromQL → SQL

`internal/query/promql` parses with the upstream Prometheus parser and compiles each AST node into a CTE:

- **Instant vectors** are `(k, labels MAP, t, v)` on the step grid.
- **Scalars** are `(t, v)`.
- **Range vectors** are a samples CTE joined to the step grid by a range join, `st ∈ (t − offset − range, t − offset]`.
- **Label operations** (`prom_keep`, `prom_drop`, `prom_set`) are DuckDB macros over sorted maps.
- **Vector matching** joins on `hash(prom_keep/prom_drop(labels))`.
- **Range functions with intricate semantics** run as Go UDFs that mirror `promql/functions.go`: `rate`, `increase`, `delta` with extrapolation, `irate`, `deriv`, `predict_linear`, `quantile_over_time`, `stddev`/`stdvar_over_time`, `changes`, `resets`. So do math functions with Go NaN/Inf semantics, and `histogram_quantile`/`histogram_fraction` on classic buckets, which call Prometheus' exported `BucketQuantile`/`BucketFraction`.
- **Simple aggregations** stay native SQL: `sum`/`avg`/`min`/`max`/`count_over_time` and the vector aggregations.
- **Native histograms:** a query that touches a metric with native-histogram samples runs on Prometheus' own engine, over the same store snapshot. All other queries keep the SQL path.

Supported: selectors and all matcher types, `offset` (including negative), `@` / `start()` / `end()`, subqueries, every aggregation (`sum`, `avg`, `min`, `max`, `count`, `group`, `stddev`, `stdvar`, `quantile`, `topk`, `bottomk`, `count_values`), arithmetic, comparison (`bool`), set operators, `on`/`ignoring`/`group_left`/`group_right`, and the standard function library.

Verification:
- **Differential test** (`go test ./internal/query/promql`):
  - The real Prometheus engine and obsd run 135 queries, range and instant,
    on the same synthetic data. Half of that data is in the lake and half
    in the hot buffer. All pass.
  - A second set of 30 queries covers native histograms: counter resets,
    schema changes, NHCB, stale markers and mixed float/histogram series.
- **Official compliance suite** (`prometheus/compliance`, against
  Prometheus 3.7.0, with native histograms enabled): **661 / 661**.

## LogQL subset

| feature | supported |
|---|---|
| Stream selectors | `= != =~ !~` (at least one non-empty matcher is required, as in Loki) |
| Line filters | `|= != |~ !~`, including `or` alternatives. Leading filters are pushed down to SQL. |
| Parsers | `json` (including field extraction, `json a="b.c"`), `logfmt`, `regexp`, `pattern`, `unpack` |
| Pipeline | label filters (string, number, duration, bytes, combined with `and`/`or`/`,`), `line_format`, `label_format`, `drop`, `keep`, `decolorize`, `unwrap` (incl. `duration()`, `bytes()`) |
| Range aggregations | `count_over_time`, `rate`, `bytes_over_time`, `bytes_rate`, `sum/avg/min/max/first/last/stddev/stdvar/quantile_over_time`, `rate_counter`, `absent_over_time`, plus `offset` and `by`/`without` on unwrapped aggregations |
| Outer expressions | `sum`, `avg`, `min`, `max`, `count`, `stddev`, `stdvar`, `topk`, `bottomk`, `sort`, `sort_desc` (`by`/`without`), arithmetic and comparison operators (`bool`), `and`/`or`/`unless`, `vector()`, `label_replace` |
| APIs | `query`, `query_range`, `labels`, `label/<name>/values`, `series`, `index/stats`, `index/volume(_range)`, `push` (protobuf+snappy, JSON), `detected_labels`, `detected_fields`, `detected_field/<name>/values`, `tail`; stub for `patterns` |

Three things to know about how logs are queried:
- **Fast path:** `count_over_time`, `rate`, `bytes_*` with only line filters (and `drop __error__`) are computed entirely in DuckDB. A wrapping `sum by (...)` is folded into the SQL grouping. Other metric queries fetch matching lines, run the pipeline in Go, and are capped by `logql.max_metric_lines`.
- **Labels on returned streams:** OTLP resource attributes listed in `logql.otlp_stream_labels` become stream labels; everything else becomes structured metadata. Each returned stream carries stream labels + structured metadata + parsed labels, as Loki does.
- **Live tail:** new lines arrive about once a second, also late ones up to 30 seconds old. A connection ends after an hour, as in Loki. A tail that falls more than 30 seconds behind skips to the present and reports it in `dropped_entries`. Browser pages of another origin are refused.
- **Level detection:** a `detected_level` field is derived from the severity or the line text.

## Traces (Jaeger API)

Endpoints, served under `/jaeger` and at the root:
- `GET /api/services`
- `/api/services/{svc}/operations`
- `/api/operations?service=&spanKind=`
- `/api/traces?service=&operation=&tags=(JSON|logfmt)&minDuration=&maxDuration=&start=&end=&limit=`
- `/api/traces/{id}`
- `/api/dependencies` (service graph from parent/child spans)

Tag filters match span attributes, resource attributes, event attributes (Jaeger log fields), and `error`, `span.kind`, `otel.status_code`. Span events become Jaeger logs, and links become `FOLLOWS_FROM` references.

## OTLP → Prometheus mapping

- **Names and labels** follow `prometheus/otlptranslator`: `_total`, unit
  suffixes, sanitized names.
  - The resource attributes `service.namespace/service.name` become `job`,
    and `service.instance.id` becomes `instance`.
  - Other resource attributes go into `target_info`.
- **Histograms** become classic `_bucket`/`_sum`/`_count` series.
  - Exponential histograms are converted to classic buckets by default,
    downscaled to at most `otlp.max_exp_histogram_buckets`.
  - With `OBSD_OTLP_EXP_HISTOGRAMS=native` they are stored as native
    histograms under the base name (no `_bucket`, `_sum`, `_count`), as
    Prometheus' OTLP receiver does: scales above 8 are reduced to 8, a scale
    below −4 is rejected, the zero threshold is 1e-128 and the reset hint is
    unknown. The limit above does not apply. Switching changes the series a
    dashboard must query, so it is not the default.
- **Delta temporality** is rejected and reported as a partial success.

## Remote write

- **Remote write 1.0:**
  - Float samples are stored.
  - Native histograms are stored too: integer, float and NHCB custom
    buckets, with stale markers and counter-reset hints.
- **Remote write 2.0 (`io.prometheus.write.v2.Request`):**
  - Supports symbols tables, float samples, native histograms (integer, float,
    and NHCB), and metric metadata.
  - Returns `204 No Content` with `X-Prometheus-Remote-Write-Written-Samples`,
    `X-Prometheus-Remote-Write-Written-Histograms`, and
    `X-Prometheus-Remote-Write-Written-Exemplars` response headers.
