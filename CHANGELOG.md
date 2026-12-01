# Changelog

All notable changes to this project will be documented in this file.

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
