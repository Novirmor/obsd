# Prometheus Scraper, Remote Write 2.0 and Agent Mode Plan

**Status:** Implemented (2026-12-08), branch `feat/agent-scraper-rw2`.

## 1. Goal

Add native Prometheus-compatible exporter scraping, full Prometheus Service Discovery, a lightweight `-roles agent` mode (with zero DuckDB/Parquet footprint), and Prometheus Remote Write 2.0 support across both receiver and sender:

1. **Remote Write 2.0 receiver (`POST /api/v1/write`):** accept `application/x-protobuf;proto=io.prometheus.write.v2.Request` (Snappy-compressed), decode `symbols[]`, float samples, native histograms (including NHCB and `StaleNaN`), and metadata, and return `X-Prometheus-Remote-Write-Written-{Samples,Histograms,Exemplars}` headers.
2. **Prometheus scraper engine (`scrape` role):** load a standard `prometheus.yml` via `-scrape-config` / `OBSD_SCRAPE_CONFIG` (`global`, `scrape_configs`, `remote_write`) without modifying `-print-config`; run full `discovery.Manager` (`static_configs`, `file_sd_configs`, `dns_sd_configs`, `docker_sd_configs`, `kubernetes_sd_configs`) and `scrape.Manager`; expose `GET /api/v1/targets` and hot-reload via `POST /-/reload` and `SIGHUP`.
3. **Lightweight agent mode (`-roles agent`):** run without opening DuckDB, DuckLake, S3 or Postgres; persist scraped series in Prometheus `tsdb/agent.DB` WAL (`OBSD_WAL_DIR`) and ship them via `storage/remote.Storage` (Remote Write 2.0 by default, or 1.0 when configured).
4. **Integrated scraper mode (`-roles scrape,ingest,query,compact`):** scrape exporters directly into `ingest.Service` in standalone or split deployments.

## 2. Phased implementation

### Phase 1 — Prometheus Remote Write 2.0 receiver

- `internal/ingest/promrw2.go` & `internal/ingest/promrw.go`: `io.prometheus.write.v2.Request` decoding (`symbols[]`, float samples, integer/float native histograms, NHCB, metadata).
- `internal/api/prom/prom.go`: RW 2.0 `X-Prometheus-Remote-Write-Written-*` response headers.
- `internal/ingest/promrw2_test.go` & `test/e2e/e2e_test.go`: unit, HTTP API and E2E verification.

### Phase 2 — Prometheus scraper engine & `scrape` role

- `internal/scrape/`: config loader (`-scrape-config` / `OBSD_SCRAPE_CONFIG`), full `discovery.Manager` (static, file, DNS, Docker, Kubernetes), `scrape.Manager`, `storage.Appendable` adapter into `ingest.Service`, `GET /api/v1/targets`, `POST /-/reload` and `SIGHUP` reload.

### Phase 3 — Lightweight `-roles agent` mode

- `internal/agent/`: `tsdb/agent.DB` + `storage/remote.Storage` (RW 2.0 / 1.0) wired into `cmd/obsd` / `internal/server` when running `-roles agent` without DuckDB/DuckLake.

### Phase 4 — E2E tests, `examples/agent/` and documentation

- Agent → RW 2.0 → obsd ingest/query E2E test, `examples/agent/`, updates to `docs/architecture.md`, `docs/environment.md`, `docs/configuration.md`, `docs/roadmap.md`, `README.md`, and full `task check` + `task test:correctness`.
