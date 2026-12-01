# Examples

Ready-to-run stacks and client configurations. Each stack builds obsd from
this repository, so the first start takes a few minutes. Both stacks were
checked with `smoke.sh` and Grafana's data-source health checks.

- [`standalone/`](standalone/): one process, one volume.
- [`split/`](split/): an ingester and a querier over Postgres, S3 and
  Valkey (Redis-compatible).

Which one to choose: [architecture and recommended setups](../docs/architecture.md#recommended-setups).

## Standalone: one process

```bash
cd examples/standalone
docker compose up -d --build --wait
../smoke.sh                                    # write and read back one metric, log and span
open http://localhost:3000                     # Grafana: Explore → obsd metrics / logs / traces
docker compose down                            # keeps the data volume; add -v to delete it
```

| Port | What |
|---|---|
| `9090` | Prometheus remote write, Loki push, OTLP/HTTP under `/otlp/v1/*`, and all read APIs |
| `4317` / `4318` | OTLP gRPC / OTLP HTTP |
| `3000` | Grafana with three data sources: metrics (Prometheus), logs (Loki), traces (Jaeger) |

- **Storage:** the catalog (a DuckDB file), the Parquet files and the WAL
  are on the `obsd-data` volume. Acknowledged writes that were not flushed
  yet survive a restart.
- **Configuration:** [`standalone/obsd.yaml`](standalone/obsd.yaml).

## Split: separate write and read processes

```bash
cd examples/split
docker compose up -d --build --wait
../smoke.sh http://localhost:14318 http://localhost:19091
open http://localhost:3000
docker compose down
```

| Service | Ports | Role |
|---|---|---|
| `ingester` | `19090`, OTLP `14317` / `14318` | `ingest,compact`: accepts writes, flushes to S3, runs retention and compaction |
| `querier` | `19091` | `query`: answers the read APIs; reads unflushed data from the ingester |
| `postgres` | — | DuckLake catalog shared by both |
| `rustfs` | — | S3-compatible object storage for the Parquet files |
| `valkey` | — | Valkey (Redis-compatible) results cache and late-write marks shared by both |
| `grafana` | `3000` | data sources point at the querier |

What the split stack needs, and why:
- **`OBSD_INGESTER_URLS`** on the querier. Without it, the querier sees data
  only after a flush, up to `ingest.flush_interval` (15 s here) later.
- **`OBSD_REDIS_ADDR`** on both processes. Without it, the querier runs
  without a results cache, because it cannot see the ingester's late
  writes.
- **A persistent WAL** (`OBSD_WAL_DIR=/data/wal` on the `ingester-data`
  volume). Without it, removing the ingester container loses acknowledged
  writes that were not flushed yet.
- **Credentials:** the stack uses example credentials in
  [`split/obsd.yaml`](split/obsd.yaml). In production, pass them as
  `OBS_S3_ACCESS_KEY`, `OBS_S3_SECRET_KEY` and `OBS_CATALOG_DSN`.

## Scraping & collecting

obsd does not scrape targets itself: run a lightweight collector (Prometheus in
agent mode, Grafana Alloy or the OpenTelemetry Collector) to scrape `/metrics`
and tail logs, then push to obsd:

| Source | Configuration |
|---|---|
| Prometheus (`--enable-feature=agent`, remote write 1.0) | [`clients/prometheus.yml`](clients/prometheus.yml): scrapes targets and ships to `http://<obsd>:9090/api/v1/write` |
| Grafana Alloy (metrics scrape + log tailing) | [`clients/alloy.alloy`](clients/alloy.alloy): `prometheus.scrape` + `loki.source.file` → `obsd:9090` |
| OpenTelemetry Collector (Prometheus scrape + OTLP) | [`clients/otel-collector.yaml`](clients/otel-collector.yaml): scrapes `/metrics` and forwards OTLP to `<obsd>:4317` |
| Grafana | Prometheus data source `http://<obsd>:9090`, Loki `http://<obsd>:9090`, Jaeger `http://<obsd>:9090/jaeger`. See [`grafana/datasources.yaml`](grafana/datasources.yaml), which also links logs to traces and back. |

In split, `<obsd>` is the ingester for writes and the querier for reads.

- **Tenants:** set with the `X-Scope-OrgID` header. Without it, requests
  use the `default` tenant.
- **Native histograms:** accepted over remote write 1.0. See
  [limitations](../README.md#limitations) for OTLP and remote write 2.0.

## Querying with `curl`

```bash
# PromQL instant query
curl -sG 'http://localhost:9090/api/v1/query' --data-urlencode 'query=up'

# LogQL range query
curl -sG 'http://localhost:9090/loki/api/v1/query_range' \
  --data-urlencode 'query=sum(count_over_time({job=~".+"}[5m]))'

# Jaeger trace search by service
curl -s 'http://localhost:9090/jaeger/api/traces?service=my-service&limit=5'
```

## The demo with generated traffic

`task dev:up` from the repository root starts obsd with a traffic generator
(`obsgen`) and a provisioned Grafana dashboard. See the
[README](../README.md#quick-start).
