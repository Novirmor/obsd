# Architecture and recommended setups

How obsd stores and serves telemetry, which deployment shapes exist, and
which one to pick. The measured numbers come from the November 2026
benchmark sessions on a 4-vCPU VPS (2 CPUs per container, 512 MiB);
their record lives in the development history.

## What obsd replaces

obsd can stand in for the storage and query side of Prometheus, Loki and
Jaeger:

- **Writes:**
  - Prometheus remote write 1.0 and 2.0 (`io.prometheus.write.v2.Request`)
  - Built-in Prometheus exporter scraping (`-roles scrape` into `ingest`, or standalone `-roles agent` forwarding via Remote Write 2.0)
  - OTLP gRPC and HTTP, for metrics, logs and traces
  - Loki push, protobuf or JSON
- **Reads:**
  - the Prometheus HTTP API (PromQL)
  - the Loki HTTP API (a LogQL subset)
  - the Jaeger query API

  Grafana's built-in Prometheus, Loki and Jaeger data sources work
  unchanged.
- **Not replaced:**
  - Built-in alerting and recording rules are available via `-roles rule`
    (integrated or standalone remote). Without `rule`, `/api/v1/rules`,
    `/api/v1/alerts` and `/api/v1/alertmanagers` answer with empty lists.

## Data flow

![obsd architecture](assets/architecture.png)

```mermaid
flowchart LR
  subgraph Sources["Write & scrape protocols"]
    RW["Prometheus remote_write 1.0 & 2.0"]
    SCRAPE["Built-in scraper & agent (-roles scrape/agent)"]
    OTLP["OTLP gRPC :4317 / HTTP :4318"]
    LOKI["Loki push"]
  end

  subgraph Ingest["Ingest (1..K HA ingesters)"]
    NORM["Normalize & tenant limits"]
    WAL["WAL (local / shared Valkey S2)"]
    HOT["Hot buffer (in-memory DuckDB)"]
  end

  subgraph Storage["Lake & Compaction"]
    LAKE["DuckLake catalog (DuckDB / SQLite / Postgres)"]
    PARQ["Parquet (local disk or S3)"]
    COMP["Compactor (merge + retention)"]
  end

  subgraph Read["Query engine & ruler (lake ∪ hot)"]
    DB["DuckDB (pinned snapshot)"]
    PROM["Prometheus API (/api/v1/*)"]
    LOG["Loki API (/loki/api/v1/*)"]
    JAE["Jaeger API (/jaeger/api/*)"]
    RULE["Ruler (-roles rule → RW 2.0 / Alertmanager)"]
  end

  RW & SCRAPE & OTLP & LOKI --> NORM
  NORM --> WAL
  NORM --> HOT
  HOT -- "1-tx flush" --> LAKE
  HOT --> PARQ
  COMP --> LAKE
  COMP --> PARQ
  LAKE -. "snapshot" .-> DB
  PARQ --> DB
  HOT -- "unflushed gens" --> DB
  DB --> PROM & LOG & JAE
  DB -.-> RULE
```

1. **Ingest** normalizes each request and applies the per-tenant limits.
   It appends the data to the write-ahead log (WAL) and to the hot buffer,
   a set of in-memory DuckDB tables, then acknowledges the request.
2. **Flush** runs every `ingest.flush_interval`, or earlier when a signal's
   hot buffer reaches `ingest.hot_max_bytes`. It writes the whole hot
   generation to Parquet in **one DuckLake transaction**.
3. **Queries** pin one lake snapshot and add exactly the hot generations
   that snapshot does not yet contain. Flush, query and compaction can run
   at the same time with no gaps and no double counting.
4. **Compaction** merges small files and applies retention. It also expires
   old snapshots and deletes files that are no longer referenced.

PromQL and LogQL are compiled to DuckDB SQL; see
[query languages](query-languages.md). The lake layout is described under
[storage](#storage) below.

## Deployment shapes

![Standalone vs Split deployment](assets/standalone-vs-split.png)

| Shape | Processes & scaling | Shared state | Freshness |
|---|---|---|---|
| **Standalone / All-in-one** | one `obsd` (`ingest,query,compact`, plus optional `scrape,rule`); vertical scaling only | none: local DuckDB/SQLite catalog and WAL; Parquet on local disk or S3 | Unflushed data is visible to queries immediately. |
| **Split** | one `ingester` (`ingest,compact`) and `1..N` stateless `querier` replicas (`query`, scales horizontally) | Postgres catalog, S3-compatible bucket, Valkey (Redis-compatible) | Unflushed data is visible when the querier has `OBSD_INGESTER_URLS`; otherwise after a flush. |
| **Split HA** | `1..K` `ingest,compact` replicas (Valkey leases, shared S2 WAL, peer forwarding) and `1..N` `querier` replicas | Postgres catalog, S3-compatible bucket, Valkey (`OBSD_WAL_BACKEND=redis`) | Unflushed data is visible immediately via parallel Arrow IPC hot reads and querier wait-and-retry. |
| **Agent / Ruler** | standalone `-roles agent` or `-roles rule` (zero DuckDB/Parquet footprint) shipping via Remote Write 2.0 | local `tsdb/agent` WAL (`OBSD_WAL_DIR`) | Remote Write 2.0 into any standalone or split `obsd`. |

```mermaid
flowchart TB
  subgraph Standalone["Standalone (single process)"]
    S_OBS["obsd (ingest + query + compact + optional scrape, rule)"]
    S_DISK["Local disk: DuckDB / SQLite catalog + WAL"]
    S_PARQ["Parquet files (local disk or S3)"]
    S_OBS <--> S_DISK
    S_OBS <--> S_PARQ
  end

  subgraph Split["Split / Split HA (1..K ingesters · 1..N queriers)"]
    ING["Ingesters (1..K replicas: ingest, compact)"]
    QRY["Queriers (1..N stateless replicas: query)"]
    WAL["WAL (local disk / shared Valkey S2)"]
    PG["Postgres (DuckLake catalog)"]
    S3["S3 / RustFS (Parquet files)"]
    VK["Valkey (cache, late marks, HA leases & WAL)"]

    ING -- "peer forward" --> ING
    ING --> WAL
    ING -- "commit" --> PG
    ING -- "flush" --> S3
    ING -. "late marks & HA WAL" .-> VK
    PG -- "snapshot" --> QRY
    S3 -- "read" --> QRY
    QRY <--> VK
    ING -- "Arrow IPC hot reads (/internal/v1/hot)" --> QRY
  end
```

### Query consistency (`lake ∪ hot`)

```mermaid
sequenceDiagram
  participant Client as Writer / Client
  participant Ing as Ingester (WAL + Hot)
  participant VK as Valkey (late marks)
  participant Lake as DuckLake + Parquet
  participant Qry as Querier

  Client->>Ing: Push metrics / logs / traces
  Ing->>Ing: Append WAL + hot DuckDB gen
  Ing-->>Client: 200 / 204 OK
  Ing->>VK: Publish late-write marks (split)

  Note over Ing,Lake: Flush interval or hot_max_bytes reached
  Ing->>Lake: 1-tx commit (Parquet + snapshot N)

  Client->>Qry: PromQL / LogQL / Jaeger query
  Qry->>Lake: Pin snapshot N
  Qry->>Ing: Fetch hot gens > N (Arrow IPC)
  Qry->>VK: Check / store cache (respecting late marks)
  Qry-->>Client: Merged result (no gaps, no duplicates)
```

Runnable examples for `standalone`, `all-in-one`, `split`, `split-ha`, `agent`, and `ruler` live in [`examples/`](../examples/README.md).

### Multi-ingester HA in split mode

When multiple `ingest,compact` replicas share Postgres, S3 and Valkey (`OBSD_REDIS_ADDR` + per-replica `OBSD_ADVERTISE_URL`):

- **Discovery & leases:** Ingesters register in Valkey (`obsd:ingesters`) with `TIME`-based heartbeats (`OBSD_LEASE_HEARTBEAT` / `OBSD_LEASE_TTL`). Queriers discover active peers dynamically and fan out `POST /internal/v1/hot` reads in parallel (`OBSD_HOT_READ_TIMEOUT`).
- **Local WAL:** each record is one CRC-checked, S2-compressed set of batches (format version 3; versions 1 and 2 still replay).
- **Shared WAL & exact-once takeover:** With `OBSD_WAL_BACKEND=redis` (opt-in; the default keeps the local WAL), batches are S2-compressed and CRC-32C framed in Valkey without TTLs. If an ingester's lease expires, a surviving ingester atomically claims the orphan, skips segments already in DuckLake (`committedSegments`), flushes uncommitted segments once, and deletes the dead keys.
- **Consistent-hash peer forwarding:** When `OBSD_PEER_FORWARD=on`, ingesters shard incoming metrics (`series_id`), logs (`stream_id`) and traces (`trace_id`) across active peers with a single-hop guard (`X-Obsd-Peer-Forward: 1`) and automatic local-write fallback on peer failure or draining (`OBSD_PEER_FORWARD_TIMEOUT`). A Valkey claim per forwarded sub-batch lets only the peer or the origin write it; when the outcome stays unknown the write fails with `503` for the client to retry.
- **Querier continuity & compactor singleton:** Queriers wait and retry (`OBSD_HOT_READ_WAIT`) while orphan WAL takeover completes, optionally falling back to partial results with API `warnings` when `OBSD_HOT_READ_STRICT=off`. Compaction and retention run under a single Valkey/Postgres leader lease (`obsd:compact:leader`).

## Recommended setups

Measured on a 4-vCPU DigitalOcean `c-4` VPS (Intel Xeon Platinum 8168 @
2.70 GHz, 2 CPUs and 512 MiB per container, 2026-12-01 `v0.1.0` L5 run).
Medians of 3 rotated passes; "2000" is the large corpus.

| | Native | Standalone | Split |
|---|---:|---:|---:|
| Metrics ingest, 2000 | **490k/s** | 301k/s | 320k/s |
| Logs ingest, 2000 | **191k/s** | 130k/s | 136k/s |
| Spans ingest, 2000 | **147k/s** | 56k/s | 58k/s |
| PromQL grouped rate, 2000 | 294 ms | **3.7 ms** | 10.0 ms |
| LogQL count, 2000 | 255 ms | **40 ms** | 51 ms |
| Trace search by service, 2000 | 513 ms | **59 ms** | 63 ms |
| Mixed dashboard p95 | **101 ms** | 244 ms | 367 ms |
| Write → visible | **10 ms** | 22 ms | 46 ms |
| Peak working set | 602 MiB | **335 MiB** | 692 MiB |

### 1. Default: standalone

Use it for a team, a project or a small cluster, where one machine with one
persistent disk is enough.

- **Smallest footprint:** 335 MiB peak in total (vs 602 MiB Native and
  692 MiB Split), with no Postgres, S3 or Valkey to run.
- **Fresher than split:** about 22 ms from write to visible, against
  about 46 ms.
- **Fast queries over large data:**
  - PromQL grouped rate over the large corpus: 3.7 ms (Prometheus: 294 ms)
  - LogQL count over the large corpus: 40 ms (Loki: 255 ms)
  - trace search by service: 59 ms (Jaeger: 513 ms)
- **Back up** the volume that holds the catalog, the Parquet files and the
  WAL.

**Start:** [`examples/standalone`](../examples/standalone/).

### 2. Split: horizontal query scaling and S3 storage

Use it when read queries must scale horizontally (`1..N` stateless `querier`
nodes behind a load balancer), when readers and writers must not share CPU and
memory, or when data must live in object storage.

- **Scaling model:** `query` nodes scale horizontally (`1..N`); `ingest`
  nodes also scale horizontally (`1..K` `ingest,compact` replicas) in split HA
  mode using Valkey cluster leases, shared S2 WAL (`OBSD_WAL_BACKEND=redis`),
  and consistent-hash peer forwarding (see [split-ha-plan.md](split-ha-plan.md)
  and [`examples/split-ha/`](../examples/split-ha/)).
- **Required settings:** without them a split deployment is slower to show
  data, or less safe.
  - **`OBSD_INGESTER_URLS` on every querier.** Without it, data shows up
    only after a flush.
  - **`OBSD_REDIS_ADDR` on every process.** Without it, the queriers run
    without a results cache.
  - **The ingester's WAL on a persistent volume.** Without it, losing the
    container loses acknowledged, unflushed writes. With the shared WAL
    (`OBSD_WAL_BACKEND=redis`, multi-ingester HA) the WAL lives in Valkey
    instead: run that Valkey with `appendonly yes` and `appendfsync always`
    on a persistent volume, or with replicas and
    `OBSD_WAL_REDIS_WAIT_REPLICAS`, or a Valkey restart loses those writes.
  - **A Postgres catalog**, shared by all processes. A DuckDB-file or
    SQLite catalog serves only one process.
- **Costs:**
  - Four more services to run: Postgres, S3 storage, Valkey (Redis-compatible),
    and a second `obsd` process (`692 MiB` peak working set vs `335 MiB`
    standalone).
  - Freshness of `46 ms` (vs `22 ms` standalone).
- **Gains over standalone:**
  - Horizontal read scaling (`1..N` queriers) and S3 object storage.
  - Slightly higher large-corpus metrics (`320k` vs `301k/s`) and logs
    (`136k` vs `130k/s`) ingest throughput with dedicated ingester CPU.

**Start:** [`examples/split`](../examples/split/).

### 3. When to keep Prometheus, Loki and Jaeger

- **Sustained ingest is the bottleneck.** At the large corpus the native
  stack is `1.5–1.6×` faster on metrics, `1.4–1.5×` on logs and `2.5–2.6×` on
  spans.
- **Freshness under 10 ms matters.** Native shows a write in `10 ms`;
  obsd takes `22–46 ms`.
- **You rely on alerting or recording rules,** or on LogQL features outside
  obsd's [supported subset](query-languages.md#logql-subset).

### Sizing

Presets set the defaults; any key can be overridden. See
[configuration](configuration.md#presets).

| Preset | Catalog | Typical use |
|---|---|---|
| `small` | DuckDB file, single process | laptops, the examples, small standalone hosts |
| `medium` | SQLite | one larger node |
| `large` | Postgres, multi-process | split deployments |

The examples raise the DuckDB memory limit to 512 MB and the container limit
to 1 GiB. The benchmark limits (512 MiB container, 192 MB DuckDB) are a
stress setting, not a recommendation.

## Durability

- **Acknowledgement:**
  - With the default `OBSD_WAL_SYNC=batch`, a write is acknowledged after
    it reaches the WAL, and the WAL is synced about every 10 ms.
  - With `OBSD_WAL_SYNC=always`, the WAL is synced before each
    acknowledgement.
  - See [environment variables](environment.md).
- **Crash recovery:**
  - Acknowledged writes that were not flushed are replayed from the WAL on
    restart.
  - SIGKILL-after-acknowledgement tests show 0 lost and 0 duplicated
    samples.
  - This holds only if the WAL directory survives the restart.
- **When the lake is unavailable** (object store, catalog, or Redis while
  late writes are pending), flushes retry and unflushed data stays in
  memory. Past `OBSD_HOT_BACKLOG_MAX_BYTES`, writes get 503 with
  `Retry-After`. A flush whose commit outcome is unknown is resolved by its
  commit token before anything is committed again, so a retry never
  duplicates rows.
- **When a disk is almost full** (`OBSD_DISK_MIN_FREE_BYTES`), writes get 503
  with `Retry-After` while there is still room to flush what was accepted.
  Queries, flushes and retention go on, merging of files waits, and writes come
  back once space is free.
- **A failed hot buffer** (an appender or WAL error) refuses writes until
  restart. `/-/healthy` and `/ready` then return 503, so a liveness probe
  restarts the process and WAL replay recovers the acknowledged writes.
- **Lake:** Parquet files and the catalog. Back up the Postgres catalog and
  the bucket together.

## Storage

| table | columns | partitioned by | flush sort order |
|---|---|---|---|
| `metrics_samples` | tenant_id, metric_name, series_id, ts, value (`NULL` = staleness marker) | tenant, year/month/day(ts) | tenant, metric, series, ts |
| `metrics_histograms` | tenant_id, metric_name, series_id, ts, schema, zero bucket, count, sum, reset hint, positive/negative spans and buckets, custom bounds, stale | tenant, year/month/day(ts) | tenant, metric, series, ts |
| `metrics_series` | tenant_id, day, series_id, metric_name, labels `MAP` (incl. `__name__`) | tenant, day | tenant, metric, series |
| `metrics_metadata` | tenant_id, day, metric_name, type, unit, help | tenant | |
| `logs` | tenant_id, ts, observed_ts, stream_id, service_name, severity_*, labels `MAP` (stream), attrs `MAP` (structured metadata), trace_id, span_id, body | tenant, day | tenant, service, stream, ts |
| `spans` | tenant_id, trace_id, span_id, parent_span_id, service_name, name, kind, start/end_ts, duration_ns, status, scope, resource_attrs/attrs `MAP`, events/links JSON | tenant, day | tenant, trace_id, start |

- **Series rows:** a series row is written once per series per day,
  deduplicated in memory. Label matchers run on that small table, and
  samples are then semi-joined on `series_id`.
- **Series ids:** the canonical label set is a sorted
  `MAP(VARCHAR, VARCHAR)` with `__name__` inside. The series id is the
  xxhash64 of the sorted labels.
- **Files:** plain Parquet under
  `s3://<bucket>/<prefix>/main/<table>/tenant_id=…/year=…/…`, or the local
  data path in standalone. The catalog maps snapshots to files.

## Multi-tenancy

- **Tenant id:** every table has a `tenant_id` column, which is also the
  first sort and partition key.
- **Header:** the tenant comes from `X-Scope-OrgID`; the header name is set
  by `auth.tenant_header`. Without it, a request uses
  `auth.default_tenant`, unless `auth.require_tenant: true`.
- **Limits:** per-tenant ingest byte-rate and active-series limits. A
  request over a limit gets HTTP 429 or gRPC `ResourceExhausted`.
