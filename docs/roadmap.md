# Roadmap

obsd is **0.x experimental software** (`v0.5.0`, 2026-12-26). The documented
contracts (lake schema, WAL layout, HTTP API surface) may still change between
minor versions, and there is no support commitment.

## Current release (`v0.5.0`): safer to rely on

Plan and acceptance criteria: [v0.5.0-plan.md](v0.5.0-plan.md).

- **Code and supply-chain checks:** Semgrep, correctness linters and a workflow
  audit in the gate, a weekly vulnerability scan, signed images with an SBOM
  (since `v0.4.1`).
- **Alerts:** state that survives a restart, and alerts on logs.
- **Logs in Grafana:** live tail, detected labels and fields.
- **Operation:** protection against a full disk, Valkey with a password and TLS.

## Previous release (`v0.4.1`, 2026-12-25)

`v0.4.1` is a security release of `v0.4.0`: a crafted OTLP request could stop
obsd ([changelog](../CHANGELOG.md)). `v0.4.0` brought the following.

The new server features are off by default. Plan and acceptance criteria for
the first three: [v0.4.0-plan.md](v0.4.0-plan.md).

- **Span metrics:** request counts, errors and durations per service from
  ingested traces, queryable with PromQL and usable in ruler alerts.
- **Access control:** a separate admin listener, TLS, and tokens for writes,
  reads and traffic between nodes.
- **Helm chart** for standalone and split.
- **[Grafana dashboards](../examples/README.md#grafana-dashboards)** for services, logs, traces and obsd itself, with
  links between the signals.
- **[Automatic backups](backup.md#automatic-backups):** a schedule, removal of old copies, and a metric that
  can raise an alert when a backup is missing.
- **Deep log pagination:** log scans continue from the time of the last line
  instead of a growing `OFFSET`.
- **Faster queries under ingest and a smaller local WAL**
  ([perf-0.4.0.md](perf-0.4.0.md#round-results)).

## Previous release (`v0.3.0`)

- **Prebuilt container images** on GHCR for `linux/amd64` and `linux/arm64`.
- **Backup and restore:** online backups of standalone lakes and a tested
  procedure for Postgres and S3 ([backup.md](backup.md)).
- **Faster log label queries:** `labels` and `series` read stream ids instead
  of every line's labels ([perf-0.3.0.md](perf-0.3.0.md)).

## Previous releases (`v0.2.x`)

`v0.2.1` is a security and dependency update of `v0.2.0`, which brought:

- **Multi-ingester HA in split mode:** horizontal write scaling (`1..K`
  `ingest,compact` nodes) with Valkey cluster leases, S2-compressed shared WAL
  (`OBSD_WAL_BACKEND=redis`), exact-once orphan WAL takeover, consistent-hash
  peer forwarding with local fallback, and querier wait-and-retry
  ([split-ha-plan.md](split-ha-plan.md), [`examples/split-ha/`](../examples/split-ha/)).
- **Prometheus Remote Write 2.0, built-in scraper, agent & ruler:**
  RW 2.0 receiver (`io.prometheus.write.v2.Request`) and sender, `-roles scrape`
  with full Prometheus Service Discovery (`static`, `file`, `dns`, `docker`,
  `kubernetes`) and live reload (`/-/reload`, `SIGHUP`), `-roles agent`
  with zero DuckDB/Parquet footprint ([agent-scraper-rw2-plan.md](agent-scraper-rw2-plan.md)),
  and `-roles rule` for alerting/recording rules and Alertmanager dispatching
  ([ruler-plan.md](ruler-plan.md)).
- **Flame graph & performance analysis toolkit:** interactive SVG+HTML flame
  graphs, differential flame graphs, bundle analyzer (`perf:flame`,
  `perf:analyze`, `perf:diff-profile`, `perf:bench-flame`), and 7 targeted
  ingest/store/PromQL allocation optimizations.

## First release (`v0.1.0`, 2026-12-01)

- **Unified store & APIs:** metrics, logs and traces stored as Parquet files
  tracked by a DuckLake catalog and queried with embedded DuckDB; Prometheus
  `remote_write` 1.0, OTLP gRPC/HTTP, Loki push; `661/661` PromQL conformance
  (including native histograms) and `80/80` upstream cases.
- **Standalone & split:** single-process standalone mode, stateless horizontal
  `query` scaling, local WAL crash recovery, write backpressure, and L1–L5
  verification.

## Next

The scope of the next release is not decided yet.

## Not planned right now

- **More performance work.** The first round is done
  ([results](perf-0.4.0.md#round-results)), and the maintainer decided on
  2026-12-25 to skip its VPS measurements, so its numbers come from a
  workstation only. Still true:
  - Dashboards slow down under maximum-rate ingest, in standalone and split
    mode. In standalone, queries compete with ingest for CPU
    ([measurements](perf-0.3.0.md#3-where-mixed-dashboard-latency-comes-from));
    [`OBSD_QUERY_PRIORITY`](perf-0.4.0.md#step-6-query-priority) lowers the p95
    from 129 to 98 ms.
  - Native Prometheus and Jaeger ingest large metric and trace corpora faster
    (obsd leads on large-corpus queries and standalone log ingest).
- Managed multi-tenant SaaS control plane or built-in user management (use a
  reverse proxy).
