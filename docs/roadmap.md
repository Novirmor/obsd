# Roadmap

obsd is **0.x experimental software** (`v0.2.1`, 2026-12-22). The documented
contracts (lake schema, WAL layout, HTTP API surface) may still change between
minor versions, and there is no support commitment.

## Current release (`v0.2.x`)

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

## Previous release (`v0.1.0`, 2026-12-01)

- **Unified store & APIs:** metrics, logs and traces stored as Parquet files
  tracked by a DuckLake catalog and queried with embedded DuckDB; Prometheus
  `remote_write` 1.0, OTLP gRPC/HTTP, Loki push; `661/661` PromQL conformance
  (including native histograms) and `80/80` upstream cases.
- **Standalone & split:** single-process standalone mode, stateless horizontal
  `query` scaling, local WAL crash recovery, write backpressure, and L1–L5
  verification.

## Near-term (`v0.3.0+`): performance & scale

- **Close the remaining large-corpus metrics/traces ingest gap** to native
  Prometheus and Jaeger (obsd already leads on large-corpus queries and
  standalone log ingest).
- **Smooth mixed-dashboard tail latency under maximum-rate ingest** in both
  standalone and split modes.
- **Log stream catalog / label-index acceleration** so LogQL `labels` and
  `series` queries do not scan label columns over the full time range.

## Planned: production & ecosystem features

- **Span metrics, trace alerting, and snapshot-pinned backups.**
- **Prebuilt container images (GHCR) and Kubernetes/Helm manifests** as
  adoption grows.

## Not planned right now

- Managed multi-tenant SaaS control plane or built-in user management (use a
  reverse proxy for authentication and TLS).
