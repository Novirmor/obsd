# Changelog

All notable changes to this project will be documented in this file.

## [0.2.0] - 2026-12-09

### Added
- **Multi-ingester HA in split mode:** horizontal write scaling (`1..K` `ingest,compact` nodes) with Valkey cluster leases, S2-compressed shared WAL (opt-in with `OBSD_WAL_BACKEND=redis`; needs a Valkey with AOF or replicas), exact-once orphan WAL takeover, consistent-hash peer forwarding with a local fallback that a per-sub-batch Valkey claim keeps from writing rows twice (an unknown outcome returns a retryable `503`), and querier wait-and-retry (`test:e2e-ha`, `examples/split-ha/`).
- **Prometheus Remote Write 2.0:** full receiver (`io.prometheus.write.v2.Request`) supporting symbols tables, float samples, native histograms (integer, float, NHCB), metric metadata, and `X-Prometheus-Remote-Write-Written-*` response headers (`TestRemoteWriteV2`).
- **Built-in scraper & lightweight agent:** `-roles scrape` (with Prometheus Service Discovery: `static`, `file`, `dns`, `docker`, `kubernetes`, plus live reload via `POST /-/reload` and `SIGHUP`) and `-roles agent` (zero DuckDB/Parquet footprint, shipping RW 2.0 to remote `obsd`, `examples/agent/`).
- **Alerting & recording rules:** `-roles rule` evaluating PromQL recording rules (written locally or via RW 2.0) and alerting rules with Alertmanager dispatching (`examples/ruler/`, `examples/all-in-one/`).
- **Flame graph & performance analysis toolkit:** `test/perf/flamegraph.py`, `test/perf/analyze.py`, and `task perf:flame`, `perf:analyze`, `perf:diff-profile`, `perf:bench-flame`.
- **Examples:** added [`examples/all-in-one/`](examples/all-in-one/) and [`examples/split-ha/`](examples/split-ha/), plus updated [`examples/README.md`](examples/README.md) and [`examples/clients/prometheus.yml`](examples/clients/prometheus.yml).

### Upgrading from 0.1.0
- The WAL stays local by default (`OBSD_WAL_BACKEND=auto` means `local`), also in split deployments that set `OBSD_REDIS_ADDR`. Set `OBSD_WAL_BACKEND=redis` only for multi-ingester HA, on a Valkey with `appendonly yes` + `appendfsync always` or with replicas and `OBSD_WAL_REDIS_WAIT_REPLICAS`; obsd warns at start-up when the Valkey has neither.
- When a node switches from a local WAL to `redis`, the rows replayed from the local segments are flushed to the lake before those segments are removed.

### Performance
- **RW 1.0 wire decoder (`promrw_wire`):** direct `protowire` decoder, arena slices, pooled HTTP/Snappy buffers, and per-request string interning (`-40.92%` sec/op, `-76.98%` B/op, `-95.22%` allocs/op in `benchstat`; `-8.5%` peak working set RAM in 6-pass A/B).
- **PromQL `pointStore` & `rateSeriesIndex`:** pooled `pointBlock`/flat `spSlab` (`-86.75%` geomean `B/op`) and zero-alloc `keyBuf` group lookups (`-94.43%` sec/op, `-99.61%` allocs/op on `RateSeriesIndex`; `-38.63%` allocs/op on `GroupedRateLarge`).
- **Arrow buffer pool (`pooledArrowAllocator`):** power-of-2 `sync.Pool` buckets preserving 64-byte alignment (`+20.05%` rows/s on `BenchmarkAppend`, `-25.82%` B/op on `BenchmarkAppendParallel`).
- **Ingest, WAL & late-write marks:** pooled `MetricPoint`/series slices in `MetricsWriter`, `slices.Grow` pre-allocation in WAL/codec, pooled late-mark ID slices and idempotent `localMarks` (`-100%` B/op & allocs/op on `BenchmarkMarkLate`).
- **Loki & OTLP ingest:** zero-alloc `DetectLevel` ASCII scanner (`-98.31%` sec/op, `-100%` allocs/op), direct byte timestamp scan in `lokijson` (`-45.15%` sec/op), pooled HTTP/Snappy buffers, and pre-boxed `LogStreamRowTemplate`/`SpanScopeRowTemplate` (`-59.39%` allocs/op on `LokiConvert`, `-27.77%` allocs/op on `SpanConvert`).
- **Combined 6-pass A/B (`main` `v0.1.0` vs `0.2.0` perf round, `--no-results-cache`):** `2000 / logs` `+11.1%`, `2000 / metrics` `+4.2%`, `mixed / log count` `-35.0%`, `mixed / all` `-6.6%`, `query-2000` working set `-18.0%`.

### Known Issues
- Mixed-dashboard tail latency under max-rate ingest remains higher than native Prometheus/Loki/Jaeger (`151 ms` standalone / `210 ms` split p95 vs `34 ms` native in local 3-pass L5).
- Split HA: when one peer rejects its part of a write (`400`, `413`, `429`), the request fails as a whole, and the parts other ingesters already wrote are written again when the client retries.
- No built-in authentication or TLS (run behind a reverse proxy on a trusted network; see `SECURITY.md`).

## [0.1.0] - 2026-12-01

Initial public experimental release.

### Added
- **Unified observability backend in Go** storing metrics, logs, and traces as Parquet files tracked by a DuckLake catalog, queried with embedded DuckDB.
- **Ingest protocols:** Prometheus remote write 1.0, OTLP gRPC (`:4317`) and HTTP (`:4318`), and Loki push.
- **Query APIs:** Prometheus HTTP API (PromQL compiled to DuckDB SQL), Loki HTTP API (LogQL subset), and Jaeger query API.
- **Native histograms:** integer, float, and NHCB histograms via remote write 1.0 (and OTLP exponential histograms with `OBSD_OTLP_EXP_HISTOGRAMS=native`), evaluated on Prometheus' engine.
- **Deployment modes:** standalone (single process, local DuckDB catalog) and split (`ingest`, `query`, `compact` roles over Postgres, S3-compatible storage, Valkey (Redis-compatible) results cache, and Arrow IPC hot reads).
- **Durability and guardrails:**
  - Local WAL with crash-recovery replay (keeps `<segment>.wal.torn` copy on damaged tail).
  - Write backpressure: `OBSD_HOT_BACKLOG_MAX_BYTES` (default 8 × `ingest.hot_max_bytes`) returns `503` + `Retry-After` (gRPC `Unavailable`) while lake flushes are behind; `/-/healthy` and `/ready` return `503` if a hot buffer fails.
  - Request and decoder bounds: `413` on decompressed bodies past 8 × `ingest.max_request_bytes` or oversized WAL records (> 256 MiB); `OBSD_HTTP_READ_TIMEOUT` (default 2m).
  - Strict start-up validation of all `OBSD_*` variables (`internal/envvar`).
  - Query admission gate with concurrency bounds and context cancellation across all read APIs, plus per-tenant rate/active-series limits.
- **Observability metrics:** `obsd_hot_backlog_bytes`, `obsd_hot_backlog_max_bytes`, `obsd_hot_buffer_failed`, `obsd_late_marks_pending`, and deterministic `/metrics` series ordering (full list in `docs/configuration.md`).
- **SQL & fuzzing hardening:** all DuckDB SQL built via `internal/sqlb` (AST-enforced literal formats, strict UTF-8 and NUL-byte handling), `test/sqlgolden`, and decoder/query/config fuzzing (`task test:fuzz`).
- **Conformance:** 661/661 PromQL conformance against Prometheus 3.7 (including native histograms) and 80/80 upstream fixture cases.
- **Examples and tooling:** runnable `examples/standalone` and `examples/split` Docker Compose stacks, collector configs (`prometheus.yml`, `alloy.alloy`, `otel-collector.yaml`), `examples/smoke.sh`, and disjoint L1–L5 `mise`/`task` quality gates.

### Known Issues
- Occasional split-mode dashboard latency spikes during ingest (350–657 ms p95 in 3 of 6 passes of the release confirmation A/B).
- Standalone peak memory grows with throughput (336 → 358 MiB under benchmark `GOMEMLIMIT=96MiB`).
- No built-in authentication, TLS, alerting/recording rules, or remote write 2.0 support yet.
