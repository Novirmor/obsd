# Examples

Ready-to-run stacks and client configurations. Each stack builds obsd from
this repository, so the first start takes a few minutes; a
[prebuilt image](#prebuilt-images) skips the build.

- [`standalone/`](standalone/): one process, one volume.
- [`all-in-one/`](all-in-one/): single-node `obsd` (`-roles ingest,query,compact,scrape,rule`) with built-in scraping, alerting/recording rules, Alertmanager, and Grafana.
- [`split/`](split/): an ingester and a querier over Postgres, S3 and Valkey (Redis-compatible).
- [`split-ha/`](split-ha/): multi-ingester HA (`2` ingesters + `2` queriers) over Postgres, S3 and Valkey (`OBSD_WAL_BACKEND=redis`).
- [`agent/`](agent/): lightweight `-roles agent` scraper (zero DuckDB/Parquet footprint) shipping via Remote Write 2.0 to standalone `obsd`.
- [`ruler/`](ruler/): standalone `-roles rule` evaluating recording and alerting rules against `obsd` and dispatching to Alertmanager.

Which one to choose: [architecture and recommended setups](../docs/architecture.md#recommended-setups).

## Grafana dashboards

Every stack here with Grafana loads the dashboards in
[`grafana/dashboards/`](grafana/dashboards/), in the folder `obsd`:

| Dashboard | Shows | Needs |
|---|---|---|
| `obsd: services` | requests, errors and durations per service and operation, error logs | `OBSD_SPAN_METRICS=on` |
| `obsd: logs` | volume by level and service, lines filtered by service, level and text | |
| `obsd: traces` | the traces of one service, by duration and tags | `OBSD_SPAN_METRICS=on` for the service list |
| `obsd: health` | ingest, flushes, queries, backups and memory of obsd itself | obsd scraped for `/metrics`, as in [`all-in-one/`](all-in-one/) |

A service leads to its logs and traces, a log line to its trace, and a span to
its logs and to the metrics of its operation. The last two links are settings of
the data sources, in [`grafana/datasources.yaml`](grafana/datasources.yaml).

**In your own Grafana,** import the JSON files and choose the data sources at the
top of each dashboard. Tested with Grafana 12.2.

## Prebuilt images

Releases from 0.3.0 on publish `ghcr.io/novirmor/obsd` for `linux/amd64` and
`linux/arm64`. Any stack here runs one instead of building:

```bash
export OBSD_IMAGE=ghcr.io/novirmor/obsd:X.Y.Z  # 0.3.0 or later
docker compose up -d --no-build --wait
```

| Tag | Follows |
|---|---|
| `X.Y.Z` | one release; use this one in production |
| `X.Y` | the newest patch release of that minor version |
| `latest` | the newest release; 0.x minor versions can change contracts |

The image includes the DuckDB extensions, so it downloads nothing at start.

### Verify an image

Releases from 0.4.1 on are signed: GitHub records which commit and workflow built
the image. Check it with the [GitHub CLI](https://cli.github.com/):

```bash
gh attestation verify oci://ghcr.io/novirmor/obsd:X.Y.Z --repo Novirmor/obsd
```

The list of packages in an image (SBOM, SPDX) is attached to each architecture;
add `-amd64` or `-arm64` to the tag and
`--predicate-type https://spdx.dev/Document/v2.3`.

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
| `9090` | Prometheus remote write 1.0/2.0, Loki push, OTLP/HTTP under `/otlp/v1/*`, and all read APIs |
| `4317` / `4318` | OTLP gRPC / OTLP HTTP |
| `3000` | Grafana with three data sources: metrics (Prometheus), logs (Loki), traces (Jaeger) |

- **Storage:** the catalog (a DuckDB file), the Parquet files and the WAL
  are on the `obsd-data` volume. Acknowledged writes that were not flushed
  yet survive a restart.
- **Configuration:** [`standalone/obsd.yaml`](standalone/obsd.yaml).

## All-in-one: built-in scraping and rules (`ingest,query,compact,scrape,rule`)

```bash
cd examples/all-in-one
docker compose up -d --build --wait
../smoke.sh
curl -sf http://localhost:9090/api/v1/targets
curl -sf http://localhost:9090/api/v1/rules
open http://localhost:3000                     # Grafana
open http://localhost:9093                     # Alertmanager
docker compose down -v
```

- Runs ingest, query, compaction, Prometheus target scraping ([`all-in-one/scrape.yml`](all-in-one/scrape.yml)), and rule evaluation ([`all-in-one/ruler.yml`](all-in-one/ruler.yml), [`all-in-one/rules.yml`](all-in-one/rules.yml)) in one binary.

## Split & Split HA: separate write and read processes

```bash
cd examples/split                              # or cd examples/split-ha
docker compose up -d --build --wait
../smoke.sh http://localhost:14318 http://localhost:19091
open http://localhost:3000
docker compose down
```

| Service | Ports (`split` / `split-ha`) | Role |
|---|---|---|
| `ingester` (`ingester-1`, `ingester-2`) | `19090` (`19092`), OTLP `14317` / `14318` | `ingest,compact`: accepts writes, flushes to S3, runs retention and compaction |
| `querier` (`querier-1`, `querier-2`) | `19091` (`19093`) | `query`: answers the read APIs; reads unflushed data from the ingesters |
| `postgres` | — | DuckLake catalog shared by all nodes |
| `rustfs` | — | S3-compatible object storage for the Parquet files |
| `valkey` | — | Valkey (Redis-compatible) results cache, late-write marks, and HA WAL/leases |
| `grafana` | `3000` | data sources point at the querier |

What the split stack needs, and why:
- **`OBSD_INGESTER_URLS`** on each querier. Without it, a querier sees data
  only after a flush, up to `ingest.flush_interval` (15 s here) later.
- **`OBSD_REDIS_ADDR`** on all processes. Without it, queriers run
  without a results cache, and multi-ingester HA cannot coordinate.
- **Persistent WAL / HA WAL:** `OBSD_WAL_DIR=/data/wal` on persistent volumes, plus, for HA only, `OBSD_WAL_BACKEND=redis` on a Valkey with AOF and per-replica `OBSD_ADVERTISE_URL` in [`split-ha/compose.yaml`](split-ha/compose.yaml) for exact-once orphan takeover and peer forwarding. The default WAL stays local.
- **Credentials:** the stack uses example credentials in
  [`split/obsd.yaml`](split/obsd.yaml). In production, pass them as
  `OBS_S3_ACCESS_KEY`, `OBS_S3_SECRET_KEY` and `OBS_CATALOG_DSN`.

## Agent & Ruler

- **Lightweight agent ([`agent/`](agent/README.md)):** runs `obsd -roles agent -scrape-config ...` with zero DuckDB/Parquet footprint, scraping `/metrics` endpoints and shipping via Prometheus Remote Write 2.0 (`io.prometheus.write.v2.Request`).
- **Standalone ruler ([`ruler/`](ruler/README.md)):** runs `obsd -roles rule -rule-config ...` querying `obsd` (`OBSD_RULE_QUERY_URL`), writing recording rules via Remote Write 2.0, and dispatching alerts to Alertmanager.

## Scraping & external collectors

obsd can scrape Prometheus targets directly (`-roles scrape` or `-roles agent`), or receive pushes from external collectors:

| Source | Configuration |
|---|---|
| Built-in scraper / agent | [`all-in-one/scrape.yml`](all-in-one/scrape.yml), [`agent/prometheus.yml`](agent/prometheus.yml) |
| Prometheus (`--enable-feature=agent`, RW 1.0/2.0) | [`clients/prometheus.yml`](clients/prometheus.yml): scrapes targets and ships to `http://<obsd>:9090/api/v1/write` |
| Grafana Alloy (metrics scrape + log tailing) | [`clients/alloy.alloy`](clients/alloy.alloy): `prometheus.scrape` + `loki.source.file` → `obsd:9090` |
| OpenTelemetry Collector (Prometheus scrape + OTLP) | [`clients/otel-collector.yaml`](clients/otel-collector.yaml): scrapes `/metrics` and forwards OTLP to `<obsd>:4317` |
| Grafana | Prometheus data source `http://<obsd>:9090`, Loki `http://<obsd>:9090`, Jaeger `http://<obsd>:9090/jaeger`. See [`grafana/datasources.yaml`](grafana/datasources.yaml), which also links logs to traces and back. |

In split, `<obsd>` is an ingester for writes and a querier for reads.

- **Tenants:** set with the `X-Scope-OrgID` header. Without it, requests
  use the `default` tenant.
- **Native histograms:** accepted over remote write 1.0, remote write 2.0, and OTLP (`OBSD_OTLP_EXP_HISTOGRAMS=native`). See [limitations](../README.md#limitations).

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
