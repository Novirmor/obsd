# Roadmap

obsd is **0.x experimental software** (`v0.1.0`, 2026-12-01). The documented
contracts (lake schema, WAL layout, HTTP API surface) may still change between
minor versions, and there is no support commitment.

## Current release (`v0.1.0`)

- **Unified store:** metrics, logs and traces stored as Parquet files tracked by
  a DuckLake catalog and queried with embedded DuckDB.
- **Ingest & query APIs:** Prometheus `remote_write` 1.0, OTLP gRPC/HTTP, Loki
  push; Prometheus HTTP API (`661/661` PromQL conformance including native
  histograms), Loki HTTP API (LogQL subset), Jaeger query API (`80/80` upstream
  cases).
- **Deployments:** standalone (single process) and split (horizontally scalable
  stateless `query` nodes + single `ingest` node over Postgres, S3 and Valkey).
- **Durability & hardening:** local WAL crash recovery, write backpressure
  (`503 Retry-After`), typed SQL builder (`internal/sqlb`), decoder/query/config
  fuzzing (`task test:fuzz`), and disjoint L1–L5 CI/local verification.

## Post-v0.1.0

- **Multi-ingester HA in split mode:** horizontal write scaling (`1..K`
  `ingest,compact` nodes) with Valkey cluster leases, S2-compressed shared WAL,
  exact-once orphan WAL takeover, consistent-hash peer forwarding with local
  fallback, and querier wait-and-retry ([split-ha-plan.md](split-ha-plan.md)).
- **Prometheus Remote Write 2.0, built-in scraper, agent & ruler:**
  RW 2.0 receiver (`io.prometheus.write.v2.Request`) and sender, `-roles scrape`
  with full Prometheus Service Discovery (`static`, `file`, `dns`, `docker`,
  `kubernetes`) and live reload (`/-/reload`, `SIGHUP`), `-roles agent`
  with zero DuckDB/Parquet footprint ([agent-scraper-rw2-plan.md](agent-scraper-rw2-plan.md)),
  and `-roles rule` for alerting/recording rules and Alertmanager dispatching
  ([ruler-plan.md](ruler-plan.md)).

## Near-term: performance & stability

- **Close the large-corpus ingest gap** to native Prometheus, Loki and Jaeger
  (currently 1.4–2.6× slower at 2,000 series; obsd already leads on large-corpus
  queries).
- **Smooth mixed-dashboard latency under heavy ingest** (reduce tail spikes in
  both standalone and split modes).
- **Log stream catalog / label-index acceleration** so LogQL `labels` and
  `series` queries do not scan label columns over the full time range.

## Planned: scale & production features

- **Span metrics, trace alerting, and snapshot-pinned backups.**
- **Prebuilt container images (GHCR) and Kubernetes/Helm manifests** as
  adoption grows.

## Not planned right now

- Managed multi-tenant SaaS control plane or built-in user management (use a
  reverse proxy for authentication and TLS).
