# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

## [0.5.0] - 2026-12-26

Alerts that survive a restart, live logs in Grafana, and protection against a
full disk. The lake schema, the WAL format and the configuration keys do not
change, so 0.4.1 and 0.5.0 can replace each other.

**Check before you update:** obsd now refuses writes while less than 5 % of a
data volume (at most 1 GiB) is free. `OBSD_DISK_MIN_FREE_BYTES` changes the
limit, and `0` turns it off.

### Added
- **A full disk no longer stops obsd:** below `OBSD_DISK_MIN_FREE_BYTES` (5 % of
  the volume, at most 1 GiB) writes get 503 with `Retry-After`, while queries,
  flushes and retention go on. Writes come back by themselves. New metrics:
  `obsd_disk_free_bytes`, `obsd_disk_size_bytes`, `obsd_disk_min_free_bytes` and
  `obsd_disk_low`.
- **Valkey with a password and TLS:** `OBSD_REDIS_PASSWORD_FILE`,
  `OBSD_REDIS_USERNAME` and `OBSD_REDIS_TLS`, with client certificates, and
  `valkey.existingSecret` and `valkey.tls` in the Helm chart. The split and HA
  suites run with them.
- **Live tail** (`/loki/api/v1/tail`) for Grafana's Live button, in standalone
  and split. `OBSD_TAIL_MAX_CONNECTIONS` limits the connections.
- **Detected labels and fields** for Grafana's Logs Drilldown:
  `detected_labels`, `detected_fields` and `detected_field/<name>/values` answer
  as Loki 3.5 does, instead of with an empty list.
- **Alerts on logs:** `OBSD_RULE_LOG_FILES` names rule files with LogQL metric
  queries, evaluated locally or over `OBSD_RULE_QUERY_URL`
  ([guide](docs/configuration.md#alerts-on-logs)).
- The all-in-one example also alerts on failing flushes and a growing backlog,
  and has a `Watchdog` alert for an external dead man's switch.

### Fixed
- **Alerts keep waiting over a restart.** The ruler started the `for:` time of
  every alert again. It now reads the `ALERTS_FOR_STATE` series back, as
  Prometheus does, with the local engine and with `OBSD_RULE_QUERY_URL`. This
  needs a place to write the series: the `ingest` role, or `remote_write` for a
  separate ruler; without one obsd warns at the start. Tuning:
  `OBSD_RULE_FOR_GRACE`, `OBSD_RULE_OUTAGE_TOLERANCE`.

## [0.4.1] - 2026-12-25

A security release: update if clients you do not fully trust can send OTLP data.
The lake schema, the WAL format and the configuration do not change, so 0.4.0
and 0.4.1 can replace each other.

### Security
- **A crafted OTLP request could stop obsd.** An exponential histogram with an
  extreme bucket offset caused a panic, and over gRPC (`:4317`) that ended the
  process. All versions up to 0.4.0 are affected; only clients that may write
  could send it. The arithmetic no longer overflows, and the gRPC receiver now
  answers any panic with an error, as the HTTP one did.

### Fixed
- **No silently incomplete results after a hot buffer failure:** when buffered
  rows could not be made visible, obsd refused writes and reported unhealthy,
  but queries went on without the lost rows. They now fail with the cause until
  a restart recovers the rows from the WAL.
- **Canceled queries stop reading from ingesters.** In split mode a querier
  went on fetching unflushed rows after the client had gone.
- **Malformed Loki requests get 400,** as from Loki, instead of an answer to the
  parameters that could be read.
- **Errors that were dropped are reported:** requests cut off at shutdown,
  temporary query tables left behind, and a failed `-print-config`.

### Changed
- **New data, WAL and backup directories are private:** obsd creates them with
  mode `0750` and WAL files with `0600`, instead of readable for every user on
  the machine. Existing ones keep their mode. A job that copies backups needs
  the same user or group.
- **Release images are signed** from this version on, with their build
  provenance and a list of their contents (SBOM). See
  [how to verify one](examples/README.md#verify-an-image).
- **More checks before a merge:** correctness and security linters
  (`golangci-lint` with `gosec`), Semgrep, `zizmor` for the workflows, and the
  versions in `THIRD_PARTY_NOTICES.md`. The security scanners also run weekly.
  Actions and base images are pinned by hash.
- Updated `klauspost/compress` to 1.21.0 and the OpenTelemetry `pdata` library
  to 1.73.0.

## [0.4.0] - 2026-12-24

Span metrics, access control, a Helm chart, dashboards and automatic backups.
New features are off by default; the lake schema and the YAML configuration do
not change. **The WAL format changes:** 0.3.0 cannot read segments written by
0.4.0, so stop obsd cleanly before going back.

### Added
- **Span metrics:** `OBSD_SPAN_METRICS=on` counts calls, errors and durations
  per service and span name from the stored traces, with the names and labels
  of the OpenTelemetry span metrics connector, for PromQL and ruler alerts.
  Off by default. See [docs/configuration.md](docs/configuration.md#span-metrics)
  and the example rules in [examples/ruler](examples/ruler/span-rules.yml).
- **Admin listener:** `OBSD_ADMIN_LISTEN` serves `/internal/*`,
  `/api/v1/admin/*`, `/api/v1/status/lake`, `/metrics` and `/-/reload` on a
  second address; the main port then answers 404 for them. Off by default.
  In split mode, point `OBSD_INGESTER_URLS` and `OBSD_ADVERTISE_URL` at it.
  See [docs/configuration.md](docs/configuration.md#admin-listener).
- **TLS:** `OBSD_TLS_CERT_FILE` and `OBSD_TLS_KEY_FILE` secure every HTTP and
  gRPC listener and are read again when they change; `OBSD_TLS_CA_FILE` adds a
  private CA for calls between nodes. Off by default. See
  [docs/configuration.md](docs/configuration.md#tls).
- **Bearer tokens:** `OBSD_READ_TOKEN_FILE`, `OBSD_WRITE_TOKEN_FILE` and
  `OBSD_ADMIN_TOKEN_FILE` hold separate tokens, which can be tied to a tenant
  and replaced without a restart. Off by default. See
  [docs/configuration.md](docs/configuration.md#tokens).
- **Automatic backups:** `OBSD_BACKUP_INTERVAL` writes backups on a schedule
  and `OBSD_BACKUP_KEEP` limits how many stay.
  `obsd_backup_last_success_timestamp_seconds` lets an alert tell when one is
  missing. Off by default. See [docs/backup.md](docs/backup.md#automatic-backups).
- **Grafana dashboards** for services, logs, traces and obsd itself, with links
  between the signals. The example stacks load them and turn span metrics on.
  See [examples](examples/README.md#grafana-dashboards).
- **Helm chart:** `deploy/helm/obsd` installs obsd on Kubernetes in standalone
  or split mode, with TLS and tokens from Secrets. See
  [docs/helm.md](docs/helm.md). `examples/smoke.sh` accepts tokens through
  `READ_TOKEN` and `WRITE_TOKEN`.

### Performance
- **Query priority:** with `OBSD_QUERY_PRIORITY=on`, writes leave a CPU to
  running queries. With both CPUs full (4 passes) the dashboard p95 goes from 129
  to 98 ms; past the machine's limit, ingest is about 5% slower. Off by default.
  See [measurements](docs/perf-0.4.0.md#step-6-query-priority).
- **Log queries with a filter after a parser** (`| json | status="500"`) find
  rare lines faster: each page starts at the time of the last line read instead
  of skipping all lines before it, and pages grow. One line among 300,000 takes
  0.9 s instead of 3.8 s (Go benchmark, 2 balanced passes on a workstation).
- **Read queries load the DuckLake catalog once:** each query now runs in one transaction, instead of loading the catalog state to prepare and again to execute. Dashboard panels over 20 small files take about 4 to 7% less time (workstation, 8 alternating runs per build, medians: log count 16.0 → 14.9 ms, traces by service 23.8 → 22.3 ms, by span tag 24.1 → 23.0 ms). Under a fixed ingest rate (`task perf:steady`, 4 passes) the dashboard median goes from 23.5 to 22.7 ms and the p95 from 35.8 to 34.6 ms, better in every pass.
- **Faster metric flushes:** a flush sorts by one precomputed series rank
  instead of tenant and metric name text, in the same row order. With both
  CPUs full (4 passes) the dashboard median goes from 90 to 81 ms and the p95
  from 185 to 153 ms, better in every pass.
- **Known series are decoded once:** remote-write senders repeat the same
  label bytes in every request, and obsd now finds the series id by a hash of
  those bytes. Decoding 500 known series takes 90 µs instead of 235 µs. With
  both CPUs full (4 passes) the dashboard median goes from 85 to 78 ms and the
  p95 from 178 to 157 ms, better in every pass.
- **Smaller local WAL:** records are S2-compressed, as the shared Valkey WAL
  already was. The WAL format is now version 3. Under the fixed ingest rate
  the disk writes 239 MB instead of 344 MB in 20 s, with the same latency and
  crash recovery time. Segments of older versions still replay. **An older
  obsd cannot read version 3 segments:** before going back to an older
  version, stop obsd cleanly, so that no segment is left.
- **Log and trace queries read fewer columns:** the hot buffer and the lake
  return only the columns a query uses. At the fixed rate (4 passes) log
  counts take about 7% less time and trace searches by service about 6%,
  better in every pass; other panels do not change.

## [0.3.0] - 2026-12-23

Prebuilt images, backups and faster log label queries. The lake schema, the WAL format and the YAML configuration do not change.

### Added
- **Prebuilt container images:** each release publishes `ghcr.io/novirmor/obsd` for `linux/amd64` and `linux/arm64` ([tags and use](examples/README.md#prebuilt-images)). The image now carries `LICENSE` and `THIRD_PARTY_NOTICES.md` in `/usr/share/doc/obsd`.
- **Backup and restore for standalone lakes:** `POST /api/v1/admin/backup` writes the catalog and its Parquet files to `OBSD_BACKUP_DIR` while obsd keeps serving, and `obsd -restore DIR` puts them back, also under other paths. [docs/backup.md](docs/backup.md) also covers Postgres and S3.

### Performance
- **Log label names, values and series:** these queries read only the stream ids of the time range and take the labels from a bounded in-memory cache, instead of reading the label map of every line. Results are unchanged. `BenchmarkLabelNames` (2,000 streams, 2M lines, workstation): 247 ms → 25 ms, the first uncached query included.
- **Measurements:** 0.2.1 against 0.2.0, and the causes of mixed-dashboard latency, in [docs/perf-0.3.0.md](docs/perf-0.3.0.md).

## [0.2.1] - 2026-12-22

A security and dependency release. The lake schema, the WAL format and the configuration do not change.

### Security
- **Go 1.27.5:** fixes six standard-library vulnerabilities that `govulncheck` finds reachable from obsd when built with Go 1.27.4 (`encoding/json`, `net/http` and `mime/multipart` among others).
- **`golang.org/x/net` v0.64.0:** fixes GO-2026-7051 (excessive CPU in IDNA processing), reachable through the ruler's remote storage configuration.

### Changed
- **Dependencies:** DuckDB 2.0.1 (`duckdb-go` v2.20001.0), Prometheus v0.317.0, Arrow Go v18.9.0, gRPC v1.86.0, `go-redis` v9.24.1, OpenTelemetry `pdata` v1.72.0 and others. Deployments that load DuckDB extensions from a directory need the 2.0.1 builds; the Docker image ships them.

### Performance
- **Dictionary entries of logs and spans:** new attribute and label sets are queued and written to the hot dictionaries as one Arrow insert once 256 or more wait (at most 4,096 stay queued between appends), instead of one appender row each, where every string was a separate cgo call. A full 65,536-row cycle with a new attribute set per row: `-38%` B/op, `-98%` allocs/op, time not significantly different (`BenchmarkDictUniqueVisible`, n=10). Small batches keep the appender, so appends made visible after every request do not change (`OBSD_APPEND_LAG=0`: no significant difference). The spans-unique write shape on a workstation (10 alternating trials, direction only): median 169k vs 165k spans/s, GC CPU unchanged.

## [0.2.0] - 2026-12-10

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
Measured on a workstation, not on the 0.1.0 VPS; method, per-pass data and regressions in [docs/perf-0.2.0.md](docs/perf-0.2.0.md).
- **RW 1.0 wire decoder (`promrw_wire`):** direct `protowire` decoder, arena slices, pooled HTTP/Snappy buffers, and per-request string interning (`DecodeRemoteWrite`: `-40.92%` sec/op, `-76.98%` B/op, `-95.22%` allocs/op). Its end-to-end A/B was too noisy to quote.
- **PromQL `pointStore` & `rateSeriesIndex`:** pooled `pointBlock`/flat `spSlab` and zero-alloc `keyBuf` group lookups (`RateSeriesIndex`: `-94.43%` sec/op, `-99.61%` allocs/op; `GroupedRateLarge`: `-5.75%` sec/op, `-43.57%` allocs/op).
- **Arrow buffer pool (`pooledArrowAllocator`):** power-of-2 `sync.Pool` buckets preserving 64-byte alignment (`Append`: `-16.70%` sec/op; `AppendParallel`: `-25.82%` B/op).
- **Ingest, WAL & late-write marks:** pooled `MetricPoint`/series slices in `MetricsWriter`, `slices.Grow` pre-allocation in WAL/codec, pooled late-mark ID slices and idempotent `localMarks` (`MarkLate`: no allocations left; the all-late case `-62.73%` sec/op, the on-time case `+125.93%`, 0.40 → 0.90 µs).
- **Loki & OTLP ingest:** zero-alloc `DetectLevel` (`-98.31%` sec/op), direct byte timestamp scan in `lokijson` (`-45.15%` sec/op), pooled buffers and pre-boxed row templates (`LokiConvert`: `-53.98%` sec/op, `-59.39%` allocs/op; `SpanConvert`: `-17.34%` sec/op, `-27.77%` allocs/op).
- **End-to-end, allocation round (6-pass A/B against `main` before it, `--no-results-cache`):** at 2000 series, logs ingest `+11.1%`, metrics `+4.2%` and **traces `-12.3%`**. The mixed-dashboard log count median is `-35.0%` (lower is better) and all panels `-6.6%`. Working set is `-18.0%` in `query-2000` but `+10.8%` in `write-200` and `+8.3%` in `query-200`. The 200-series ingest rows were too noisy to judge.

### Known Issues
- Trace ingest at 2000 series was `12.3%` slower after the allocation round, in all 6 passes of its A/B. Not bisected yet ([docs/perf-0.2.0.md](docs/perf-0.2.0.md#2-end-to-end-ab-of-the-allocation-round)).
- Mixed-dashboard tail latency under max-rate ingest remains higher than native Prometheus/Loki/Jaeger: p95 `151 ms` standalone and `210 ms` split against `34 ms` native (scoreboard profile on the workstation, 3 trials, results cache on).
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
