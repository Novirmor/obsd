# Benchmarks: obsd vs Prometheus / Loki / Jaeger

How obsd is measured against Prometheus, Loki and Jaeger, and what the
ecosystem publishes for context.

- **Numbers:** the November 2026 sessions (rotated A/Bs through the
  harnesses below, on a 4-vCPU VPS) are the current scoreboard; their
  session-by-session record lives in the development history, and the
  headline outcome is summarized in the [roadmap](roadmap.md) and the
  README. A distillation of shipped changes, rejected ideas and traps
  is in [lessons learned](lessons-learned.md).

Two harnesses:

1. **`test/perf/modes.py`**: the replay harness behind every published
   scoreboard. It runs standalone, split and the native stack on a fixed
   corpus, with balanced A/B orders (`--stage`). See
   [Go performance tooling](go-perf-tooling.md#end-to-end-ab-modespy-flags).
2. **`task perf:stack-up` + `task perf:stack`**: a quick head-to-head of obsd
   against real Prometheus, Loki and Jaeger containers on one machine.

## Published reference points

Sourcing note: the Prometheus numbers below were re-verified against the official
docs in November 2026; the other links are well-known primary sources that could
not be re-fetched from this machine (network-restricted). Treat them as leads,
not gospel: vendor-run benchmarks favor the vendor.

### Prometheus (metrics)

| Claim | Source |
|---|---|
| Local TSDB stores ~**1–2 bytes/sample** on disk after compaction; capacity ≈ `retention_s × samples/s × bytes_per_sample` | Official storage docs (verified 2026-11): <https://prometheus.io/docs/prometheus/latest/storage/> |
| A single instance ingests on the order of **1M samples/s** ("writing a TSDB from scratch", 2017-era hardware) | Fabian Reinartz's TSDB blog: <https://fabxc.org/blog/2017-04-10-writing-a-tsdb/> |
| Reliable operation with **tens of millions of active series** per instance | Official FAQ (verified 2026-11): <https://prometheus.io/docs/introduction/faq/> |
| Ingest is WAL-first (128 MB segments, 2 h head blocks); queries hit the head for recent data | Official storage docs (verified 2026-11) |

Tooling: `promtool tsdb analyze`, the `tsdb` benchmark util in
`github.com/prometheus/prometheus`, and the official PromQL compliance suite we
already run in `task test:correctness`.

### Loki (logs)

- Grafana's load-testing tool is **`miniwi`** (`grafana/loki/cmd/miniwi`), which
  replaced the older distributed bench setup; Loki 3.x scale claims
  ("hundreds of MB/s per single-binary read-write path") come from Grafana blog
  posts such as the Loki 3.0/3.2 announcements. <https://github.com/grafana/loki>
- There is no neutral, widely-accepted Loki benchmark; published numbers are
  vendor-run on vendor hardware.

### Jaeger (traces)

- Jaeger publishes no official throughput numbers. Operator guidance: all-in-one
  is dev-only; real deployments pair collectors with Elasticsearch/Cassandra and
  land in the **thousands to tens of thousands of spans/s per collector** range.
  <https://www.jaegertracing.io/docs/>
- For industry context, Grafana's Tempo benchmark write-ups (e.g. "1.8B spans,
  ~15B spans/day clusters", 2022) are the most detailed public trace-store
  numbers (vendor-run). <https://grafana.com/blog/>

### Comparative / third-party

- **VictoriaMetrics** repeatedly publishes Prometheus-remote-storage benchmarks
  claiming multi-x advantages over Prometheus/Thanos/Cortex (vendor-run):
  <https://victoriametrics.com>.
- **Grafana Mimir** "1 billion active series" benchmark series (vendor-run):
  <https://grafana.com/blog/>.
- ClickHouse-based observability comparisons (SigNoz, QuestDB, etc.) are the
  closest architectural relatives to obsd's Parquet/DuckDB lake approach;
  Last9 and various community repos have TSDB-vs-OLAP comparisons of uneven
  quality.

**Takeaway for obsd:** the honest comparison set for a single-node PoC is
single-node Prometheus/Loki/Jaeger with default configs, which is what
`task perf:stack-up` provides. Absolute records from vendor clusters are not the
right yardstick and are quoted above only for context.

## Our harness

```
task perf:stack-up                              # obsd + RustFS + Prometheus + Loki + Jaeger
task perf:stack                                 # 60s ingest per signal + query suite, markdown report
task perf:stack -- -series 10000 -duration 120s # size matrix
task perf:stack-down
```

What it does (`cmd/obsbench`):

- **Metrics:** Prometheus remote write (snappy/protobuf), `writers` × `batch`
  series per request over `-series` active series; then, after an explicit obsd
  flush: instant `rate()`, grouped `query_range`, `topk`, series lookup; p50 /
  p95 / max over `-iterations` runs against **the same window on both systems**.
- **Logs:** Loki JSON push with strictly increasing timestamps; then a line
  filter over the window, `count_over_time` instant, label values.
- **Traces:** OTLP gRPC (10 traces × 10 spans per export) to obsd and to
  Jaeger's OTLP receiver; then `/api/services` and a service search on both
  (the two APIs are wire-compatible for this subset).
- **Resources:** `docker stats` sampled every 3 s per container (avg/max CPU,
  max mem).
- The report is printed and saved under `bench/` (gitignored).

Fairness caveats (also printed in the report):

- Reference systems are **single-node, default-config containers**. This
  measures the software on equal hardware, not their clustered ceiling.
- obsd flushes to the RustFS lake every 5 s **during** the run, so its ingest
  numbers include Parquet writes + S3 PUTs; Prometheus also pays WAL fsyncs,
  Loki pays WAL + chunk flushes to its local filesystem.
- obsd per-tenant limits are raised in `deploy/config/compose-bench.yaml` so we
  measure the engine, not the throttle (small preset would cap at 5 MB/s).
- The query suites are intentionally identical requests against compatible APIs,
  but the engines are free to execute them however they like.
