# Upstream correctness cases

`go test ./test/upstream` runs against obsd HTTP handlers and a temporary DuckLake
catalog. The Jaeger, Loki and OTLP checks read once from the hot buffer and again
after an HTTP admin flush. All fixture timestamps are fixed; no demo traffic,
Docker services or upstream checkouts are needed to run these tests.

| Source (pinned) | What we replay and compare |
|---|---|
| [Jaeger v1.65.0 storage integration fixtures](https://github.com/jaegertracing/jaeger/tree/b3be0117dc69484a47addb38aa18f599315622da/plugin/storage/integration/fixtures) | `jaeger/` contains the original `queries.json` and all 24 trace files it references. As in [`testFindTraces`](https://github.com/jaegertracing/jaeger/blob/b3be0117dc69484a47addb38aa18f599315622da/plugin/storage/integration/integration.go#L325-L357), load them together, then run all 22 searches. The adapter translates fixture spans into OTLP and compares the **multiset of trace IDs, span IDs and operations** returned by the Jaeger HTTP API. This is a search test, not a byte-for-byte test of Jaeger's storage plugin or UI serialization. |
| [Grafana Loki v2.2.0 `TestEngine_RangeQuery`](https://github.com/grafana/loki/blob/a27c79913c43d02b62a4b2f479bd77e9aa6b3617/pkg/logql/engine_test.go) | `loki_test.go` adapts five cases: grouped and ungrouped max rate, grouped filtered count, byte windows, and boolean comparison. Loki's mock supplies extracted samples; the adapter pushes actual log lines with those offsets and byte lengths and compares all resulting timestamps, values and labels. The clock is shifted by a constant, and the expected unaggregated stream includes obsd's push-time `service_name` and `detected_level`. These are selected engine vectors, not the full Loki suite. |
| [OpenTelemetry Protocol v1.5.0 examples](https://github.com/open-telemetry/opentelemetry-proto/tree/2bd940b2b77c1ab57c27166af21384906da7bb2b/examples) | `otlp/{trace,logs,metrics}.json` are unmodified upstream **examples**, not a conformance suite. Ingest the JSON and query the resulting span, log and gauge. The metrics fixture includes three delta points; the test requires exactly three reported rejections. |
| Prometheus v3.7.0 native-histogram API JSON | `prom/native_histogram.bin` is the remote-write body for one float histogram (schema 1, count 10, sum 23.5, zero bucket 2, positive counts 1/2/5). `prom/native_histogram_{instant,range}.json` are Prometheus' own responses to `query` and `query_range` at the sample's timestamp, captured with `--enable-feature=native-histograms --web.enable-remote-write-receiver`. `internal/api/prom/histogram_json_test.go` decodes the body and requires obsd's encoder to produce the same JSON; `test/upstream/prom_native_test.go` replays the body over HTTP and compares both endpoints hot and after a flush. |
| Prometheus v3.7.0 OTLP exponential histogram | `otlp/exp_histogram.json` is an OTLP metrics body written for obsd: one cumulative exponential histogram (scale 2, negative, zero and positive buckets with a gap) at two timestamps 30 s apart. `prom/otlp_exp_histogram_queries.json` holds Prometheus' own responses after the body was POSTed to `/api/v1/otlp/v1/metrics` with `--web.enable-otlp-receiver --enable-feature=native-histograms`: the selector, `query_range`, `histogram_quantile` over `rate`, `histogram_count`, `histogram_sum` and `sum by (job) (rate(...))`. `test/upstream/otlp_exp_histogram_test.go` replays the body with `OBSD_OTLP_EXP_HISTOGRAMS=native` and compares every response, hot and after a flush. |
| Grafana Loki 3.5.0 detected labels and fields | `loki/detected.json` holds a push body written for obsd and Loki's own answers (`grafana/loki:3.5.0`) to `detected_labels`, `detected_fields` and `detected_field/<name>/values`. The push was recorded at the current time and its times were then fixed; the answers hold no times. The lists are sorted, because Loki returns them in random order. Known differences, left out of the push: a field with mixed value types (Loki reports the type of one line, obsd one that fits all), empty JSON strings (obsd drops them), and words such as "error" in plain text, from which only Loki derives a level. |

The relevant upstream licenses and Jaeger's NOTICE are alongside the fixtures.
When updating, replace files from the pinned source, review the expected cases
and update the commit links here. Do not regenerate expected results from obsd.

PromQL uses the separate `test/compliance` module, pinned in its `go.mod`. It runs
the official queries against obsd and a real Prometheus (with native histograms
enabled). `task test:correctness` and `task test:compliance` run the full suite
and propagate its exit status.
