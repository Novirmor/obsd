# Configuration and operations

```
obsd -config file.yaml [-preset small|medium|large] [-roles ingest,query,compact,scrape|agent|rule] [-scrape-config prometheus.yml] [-rule-config ruler.yml] [-print-config]
```

- **Config file:** it selects a preset and can override any key.
  `-print-config` prints the merged result.
- **Presets:** embedded in the binary (`internal/config/presets/`).
- **Roles:** `-roles` chooses which roles a process runs. The default is
  all three.
- **Environment:** runtime knobs (`OBSD_*`) and the overrides for secrets
  and endpoints are listed in [environment variables](environment.md).
  - The overrides are `OBS_S3_ENDPOINT`, `OBS_S3_ACCESS_KEY`,
    `OBS_S3_SECRET_KEY`, `OBS_S3_BUCKET`, `OBS_CATALOG_TYPE` and
    `OBS_CATALOG_DSN`.

Ready-made files: [`examples/standalone/obsd.yaml`](../examples/standalone/obsd.yaml),
[`examples/split/obsd.yaml`](../examples/split/obsd.yaml) and
[`deploy/config/`](../deploy/config/).

## Presets

| key | small (laptop/dev) | medium | large |
|---|---|---|---|
| `ingest.flush_interval` | 15s | 30s | 60s |
| `ingest.hot_max_bytes` (per signal, triggers early flush) | 64MB | 512MB | 2GB |
| `ingest.max_request_bytes` | 4MB | 16MB | 64MB |
| `storage.catalog.type` | duckdb (single process) | sqlite | postgres (multi-process) |
| `storage.parquet` row group / zstd level | 64k / 1 | 122k / 3 | 256k / 3 |
| `storage.target_file_size` | 64MB | 256MB | 512MB |
| `compaction.interval` | 10m | 5m | 2m |
| `retention` metrics / logs / traces | 3d / 3d / 3d | 30d / 14d / 7d | 90d / 30d / 14d |
| `query.duckdb` threads / memory_limit | 2 / 1GB | 8 / 8GB | all / 32GB |
| `query.max_concurrent` / `timeout` | 4 / 30s | 16 / 60s | 64 / 2m |
| `limits.per_tenant.max_active_series` | 100k | 2M | 20M |
| `limits.per_tenant.ingest_rate_bytes` | 5MB/s | 50MB/s | 500MB/s |

**Request size:** `ingest.max_request_bytes` bounds the body as sent.
A gzip or snappy body may decompress to at most 8 times that; past it the
request gets 413. A request whose write-ahead log record would exceed
256 MiB also gets 413 (gRPC `InvalidArgument`), since replay could not read
it back.

**Query admission:** `query.max_concurrent` and `query.timeout` gate every
read API (Prometheus, Loki, Jaeger), not only PromQL. Requests queue for a
slot; a request that waits out the deadline is refused with 503 before it
reaches the engine, and a client disconnect or the deadline cancels the
running DuckDB query through the request context. `obsd_query_active` and
`obsd_query_cancelled_total` on `/metrics` show the state.

Shared defaults live in `presets/base.yaml`:
- `promql.lookback_delta: 5m`
- `logql.max_lines: 5000`
- the OTLP translation strategy (`UnderscoreEscapingWithSuffixes`)
- the resource attributes promoted to Loki stream labels
- listen addresses

## Roles

| Role | Serves | Notes |
|---|---|---|
| `ingest` | remote write (v1 and v2), OTLP, Loki push; flushes to the lake | owns the WAL |
| `query` | Prometheus, Loki and Jaeger read APIs | A query-only process reads unflushed data when `OBSD_INGESTER_URLS` lists the ingesters. Without it, data appears after a flush. |
| `compact` | retention, file merging, snapshot expiry, file cleanup | run it once per lake |
| `scrape` | Prometheus exporter scraping (`-scrape-config` / `OBSD_SCRAPE_CONFIG`) | writes directly to `ingest`; supports `static`, `file_sd`, `dns_sd`, `docker_sd`, `kubernetes_sd` |
| `agent` | lightweight Prometheus Agent (WAL-only `tsdb/agent` + `remote_write`) | standalone role only; zero DuckDB/Parquet/S3/Postgres footprint ([example](../examples/agent/README.md)) |
| `rule` | Prometheus alerting & recording ruler (`-rule-config` / `OBSD_RULE_CONFIG`) | integrated with `ingest`/`query`, or standalone remote with `OBSD_RULE_QUERY_URL` and RW 2.0 ([example](../examples/ruler/README.md)) |

Which combination to deploy:
[architecture and recommended setups](architecture.md#recommended-setups).

## Tenants and limits

- **Tenant header:** `X-Scope-OrgID`, configurable with
  `auth.tenant_header`.
  - Without the header, a request uses `auth.default_tenant`.
  - With `auth.require_tenant: true`, the header is required.
- **Tenant ids:** must match `[a-zA-Z0-9_.-]{1,150}`.
- **Limits:** a request over a per-tenant ingest byte-rate or active-series
  limit gets HTTP 429 with `Retry-After: 1` (or gRPC
  `ResourceExhausted`). Nothing is dropped silently: retry after the
  header's delay.

## Span metrics

With `OBSD_SPAN_METRICS=on`, each ingester counts the spans it stores and
writes the totals as normal metrics, so PromQL, retention, backups and ruler
alerts work on them. Names, labels and buckets are those of the OpenTelemetry
span metrics connector:

| Metric | Type |
|---|---|
| `traces_span_metrics_calls_total` | counter |
| `traces_span_metrics_duration_milliseconds` | classic histogram |

Ready-made charts: the [Grafana dashboards](../examples/README.md#grafana-dashboards).

Labels: `service_name`, `span_name`, `span_kind` (`SPAN_KIND_SERVER`, …),
`status_code` (`STATUS_CODE_ERROR`, …) and `instance`. Example rules:
[span-rules.yml](../examples/ruler/span-rules.yml).

- **Sum over `instance`.** Each ingester has its own counters. `instance` is
  `OBSD_NODE_ID`, or host and port without it. It must be unique, and stay
  the same over a restart.
- **Counters restart from zero** with the process, which `rate()` handles. A
  clean stop writes the last values first. After a crash, the spans since the
  last write are stored but not counted: WAL replay does not count again.
- **Keep span names few:** names with ids in them reach
  `OBSD_SPAN_METRICS_LIMIT` quickly. Watch
  `obsd_span_metrics_overflow_spans_total`.
- **An hour without spans** ends a combination's series.
- **Do not also send** the connector's own metrics for the same services:
  they have the same names.

## Alerts

The `rule` role evaluates Prometheus rule files and sends alerts to
Alertmanager. The [all-in-one rules](../examples/all-in-one/rules.yml) watch
obsd itself and include an always-firing `Watchdog` alert: route it to a service
outside this machine that raises an alarm when it stops arriving.

### Alerts over a restart

The ruler stores since when each alert is active (`ALERTS_FOR_STATE`) and reads
it back at the start, so a `for:` wait goes on; the time the ruler was down does
not count. This needs a place to write to: the `ingest` role in the same
process, or `remote_write` for a separate ruler. As in Prometheus, an alert with
a `for:` below 10 minutes starts its wait again
([`OBSD_RULE_FOR_GRACE`](environment.md)). An alert that is resolved is
recognized as ended only if its group runs at least every 5 minutes.

### Alerts on logs

Files named in `OBSD_RULE_LOG_FILES` have the format of Prometheus rule files,
with LogQL metric queries as expressions
([example](../examples/ruler/log-rules.yml)). Recording rules work too and store
metrics. A separate ruler sends these queries to the Loki API below
`OBSD_RULE_QUERY_URL`.

```yaml
groups:
  - name: logs
    rules:
      - alert: ShopErrors
        expr: sum(count_over_time({service_name="shop"} |= "error" [5m])) > 10
```

## Operations endpoints

### Admin listener

`/internal/*`, `/api/v1/admin/*`, `/api/v1/status/lake`, `/metrics` and
`/-/reload` by default share the main HTTP port
(`:9090`) with the query and ingest APIs. Set `OBSD_ADMIN_LISTEN` (for example
`:9091`) to move them to a listener of their own. The main port then answers
404 for them. Keep the admin port on a network that clients cannot reach; see
[SECURITY.md](../SECURITY.md).

- **`/ready`, `/-/ready` and `/-/healthy`** answer on both ports.
- **Point the other nodes at the admin port:** `OBSD_INGESTER_URLS` on
  queriers and `OBSD_ADVERTISE_URL` on ingesters. With the main port, queries
  that need unflushed data fail. obsd logs a warning when an ingester
  advertises its main port.
- **Point Prometheus at the admin port** for `/metrics`.
- The agent and the standalone ruler follow the same variable.

### TLS

`OBSD_TLS_CERT_FILE` and `OBSD_TLS_KEY_FILE` switch the HTTP, admin, OTLP/HTTP
and OTLP/gRPC listeners to TLS 1.2 or later. They no longer answer plain
HTTP. obsd reads the files again within 10 seconds of a change, so a renewed
certificate needs no restart. If the new files are broken, it logs an error
and keeps the last good pair.

- **Between nodes:** use `https://` in `OBSD_INGESTER_URLS`,
  `OBSD_ADVERTISE_URL` and `OBSD_RULE_QUERY_URL`. The certificate must name
  the hosts in these URLs. For a private CA, set `OBSD_TLS_CA_FILE` on every
  node that calls another one.
- **Pprof** (`OBSD_PPROF_ADDR`) has neither TLS nor tokens. Keep it on
  localhost.

### Tokens

Each class of routes has its own file of tokens:

| Variable | Opens |
|---|---|
| `OBSD_READ_TOKEN_FILE` | the Prometheus, Loki and Jaeger query APIs, and `/metrics` with a token that has no tenant |
| `OBSD_WRITE_TOKEN_FILE` | remote write, Loki push and OTLP over HTTP and gRPC |
| `OBSD_ADMIN_TOKEN_FILE` | the routes of the [admin listener](#admin-listener), on whichever port they are |

A file has one token per line, of at least 16 characters, for example from
`openssl rand -hex 32`. A tenant after the token ties it to that tenant.
Empty lines and lines that start with `#` are skipped:

```
# Grafana
<token of Grafana>
# team acme sees only its own data
<token of acme> acme
```

Clients send `Authorization: Bearer <token>`. Without a known token the answer
is 401, and 403 when the token is for another class or tenant.

- **All or nothing:** once one file is set, every route except `/ready`,
  `/-/ready` and `/-/healthy` needs a token. Classes without a file are
  refused, and obsd logs a warning at start.
- **A tied token** selects its tenant, so the client need not send the tenant
  header. Scrape targets, rules and alerts belong to the node, not to a
  tenant: every read token sees them.
- **Between nodes:** a node sends the first token of its own files, admin to
  other ingesters and read from the standalone ruler to
  `OBSD_RULE_QUERY_URL`. Give all nodes the same admin file.
- **Rotation:** obsd reads the files again within 10 seconds of a change. Add
  the new token as a second line on every node, then move it to the first
  line, then remove the old one. An empty or broken file does not count: obsd
  logs an error and keeps the last good tokens.
- **Turning tokens on** in a running cluster interrupts the traffic between
  nodes until all of them are restarted with the files.
- **Remote write** from the agent and the standalone ruler takes its token and
  CA from `authorization` and `tls_config` in the Prometheus configuration.
- **Use TLS as well.** Without it, tokens cross the network in clear text.

### Endpoints

| Endpoint | What |
|---|---|
| `GET /metrics` | self metrics: ingest counters, flushes, hot bytes |
| `GET /ready` | 200 while ready; 503 before readiness, during shutdown, and once a hot buffer has failed. `/-/ready` always returns 200. |
| `GET /-/healthy` | 200, or 503 once a hot buffer has failed (an appender or WAL error). A failed buffer refuses writes until restart, so use this endpoint as the liveness probe: the restart replays the WAL. `obsd_hot_buffer_failed` reports the same state. |
| `GET /api/v1/status/lake` | file, byte and row counts per table, and the hot buffer size |
| `GET /api/v1/targets` | active and dropped Prometheus scrape targets when `scrape` or `agent` is enabled |
| `GET /api/v1/rules`, `GET /api/v1/alerts`, `GET /api/v1/alertmanagers` | rule groups, active alerts and discovered Alertmanagers when `rule` is enabled |
| `POST /-/reload` | hot-reload `OBSD_SCRAPE_CONFIG` and `OBSD_RULE_CONFIG` without restarting (also triggered by `SIGHUP`) |
| `POST /api/v1/admin/flush`, `POST /api/v1/admin/compact` | force a flush or a compaction |
| `POST /api/v1/admin/backup` | write a [backup](backup.md) to `OBSD_BACKUP_DIR` and answer with its path; 409 while another one runs. Served only when that variable is set. |

`obsd -restore DIR` restores a [backup](backup.md) and exits.
`obsd -install-extensions DIR` downloads the DuckDB extensions ahead of
time. The Docker images already contain them.

## Self metrics

`GET /metrics` serves these, in the Prometheus text format.
`tools/checkdocs.py` keeps this list in sync with the code.

| Metric | Meaning |
|---|---|
| `obsd_build_info` | version and preset |
| `obsd_ingest_requests_total` | ingest requests |
| `obsd_ingested_samples_total`, `obsd_ingested_series_rows_total`, `obsd_ingested_log_lines_total`, `obsd_ingested_spans_total` | rows accepted per kind |
| `obsd_rejected_samples_total` | samples rejected (limits, delta temporality, invalid) |
| `obsd_ingest_write_groups_total`, `obsd_ingest_write_group_requests_total` | coalesced hot-buffer appends and the requests they carried, per signal |
| `obsd_ingest_appender_flushes_total` | appender flushes that made buffered rows visible, per signal |
| `obsd_hot_bytes` | bytes buffered in memory, per signal |
| `obsd_hot_backlog_bytes`, `obsd_hot_backlog_max_bytes` | rotated data waiting for a lake commit, and the limit past which writes get 503 |
| `obsd_disk_free_bytes`, `obsd_disk_size_bytes`, `obsd_disk_min_free_bytes` | free space, size and write limit of each volume with data of this process, by `path` |
| `obsd_disk_low` | 1 while writes are refused because a volume is almost full |
| `obsd_hot_buffer_failed` | 1 once a hot buffer refuses writes until restart |
| `obsd_flushes_total`, `obsd_flush_errors_total`, `obsd_flush_conflicts_total` | lake flushes, failed flushes, and commit conflicts retried in place |
| `obsd_backup_last_success_timestamp_seconds`, `obsd_backups_total`, `obsd_backup_errors_total` | time of the newest complete [backup](backup.md) (0: none), backups completed and failed; only with `OBSD_BACKUP_DIR` |
| `obsd_compactions_total`, `obsd_compaction_errors_total` | lake maintenance runs and failures |
| `obsd_wal_replayed_rows_total`, `obsd_wal_torn_tail_bytes`, `obsd_wal_unclean_shutdown` | what WAL recovery found at startup, per signal |
| `obsd_wal_takeovers_total`, `obsd_wal_takeover_rows_total` | orphan WAL takeover attempts by outcome (`ok`, `error`), and recovered rows per signal |
| `obsd_late_marks_pending` | series whose late-write marks wait for Redis (split mode) |
| `obsd_promql_results_cache_total` | range queries by results-cache outcome |
| `obsd_query_active`, `obsd_query_cancelled_total` | queries holding a slot, and queries cancelled by the deadline or a disconnect |
| `obsd_tail_connections` | open live tail connections |
| `obsd_query_hot_only_reads_total` | query relations built from hot data alone |
| `obsd_hot_read_retries_total`, `obsd_hot_read_partial_total` | remote hot-read retries during orphan takeover, and queries that fell back to partial hot results |
| `obsd_cluster_ingesters` | ingester registrations observed in Valkey by state (`active`, `draining`, `orphaned`) |
| `obsd_peer_forward_requests_total` | consistent-hash peer-forward requests by signal (`metrics`, `logs`, `traces`) and outcome (`ok`, `local_fallback`, `error`) |
| `obsd_span_metrics_series`, `obsd_span_metrics_overflow_spans_total`, `obsd_span_metrics_write_failures_total` | [span metrics](#span-metrics): label combinations now, spans counted past the limit, failed writes (the next one catches up); only when they are on |
| `obsd_duckdb_memory_bytes`, `obsd_duckdb_temporary_storage_bytes` | DuckDB memory and disk spill, per tag |
| `obsd_go_cpu_seconds_total`, `obsd_go_gc_cpu_seconds_total`, `obsd_go_gc_cycles_total`, `obsd_go_heap_objects_bytes`, `obsd_go_heap_released_bytes`, `obsd_go_memory_mapped_bytes`, `obsd_go_maxprocs`, `obsd_go_cgo_calls_total` | Go runtime: CPU, GC, heap (DuckDB memory excluded), cgo crossings |
