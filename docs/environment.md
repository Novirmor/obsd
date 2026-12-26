# Environment variables

Runtime and benchmark knobs introduced during optimization. Some are environment
variables rather than config fields, so the config file and the
`-print-config` output stay unchanged.

The original configuration overrides use `OBS_*` (see the
[configuration section](configuration.md#presets)); newer server
knobs generally use `OBSD_*`. Test and benchmark tooling also uses both
prefixes. These are existing interfaces, not interchangeable aliases.

## Durability and ingest

| Variable | Default | Meaning |
|:---|:---|:---|
| `OBSD_WAL_BACKEND` | `auto` | `auto` and `local`: local WAL files (off when `OBSD_WAL_DIR=off`), also when Valkey is configured. `redis`: Valkey shared WAL (`OBSD_WAL_REDIS_ADDR` or `OBSD_REDIS_ADDR`), needed for multi-ingester HA; it is only as durable as that Valkey, so run it with `appendonly yes` + `appendfsync always` or set `OBSD_WAL_REDIS_WAIT_REPLICAS` (obsd logs a warning otherwise). Rows replayed from a local WAL are flushed to the lake before the switch. `off`: disable WAL. |
| `OBSD_BACKUP_DIR` | unset | Directory for [backups](backup.md); turns on `POST /api/v1/admin/backup`. Needs the `ingest` and `compact` roles in one process, a DuckDB or SQLite catalog and `storage.local_data_path`; obsd refuses to start otherwise. |
| `OBSD_BACKUP_INTERVAL` | unset (off) | Write a [backup](backup.md#automatic-backups) to `OBSD_BACKUP_DIR` whenever the newest one there is older than this, at least `1m`. |
| `OBSD_BACKUP_KEEP` | `7` | How many backups to keep after a scheduled one, at least `1`. Backups made on request in the same directory count too. |
| `OBSD_WAL_DIR` | `<catalog dsn>.obsd-wal` for a file catalog; beside the DuckDB temp directory for postgres; otherwise off | Write-ahead log directory, one log per signal. `off` disables the WAL: ACKed hot data can be lost on a crash. An explicit directory enables the WAL even without the `ingest` role. |
| `OBSD_WAL_REDIS_ADDR` | unset (falls back to `OBSD_REDIS_ADDR`) | Dedicated Valkey/Redis `host:port` for the shared ingester WAL (no-TTL keys, `noeviction` policy recommended). |
| `OBSD_WAL_REDIS_WAIT_REPLICAS` | `0` | Ingester only: if `> 0`, run Valkey `WAIT <n> 1000` after each WAL segment write to wait for synchronous replica acknowledgement before ACKing writes. |
| `OBSD_WAL_SYNC` | `batch` | `batch`: ACK follows the write, not fsync; both implementations attempt periodic sync at roughly 10 ms intervals, including under sustained traffic. Scheduling and disk latency mean this is not a hard deadline. OS crash or power loss can lose ACKed writes. `always`: fsync before ACK. `off`: no periodic fsync. All modes depend on WAL storage surviving restart. |
| `OBSD_APPEND_LAG` | `50ms` | Target delay before buffered ACKed rows are made visible. Scheduling and load can delay the background pass; rows can also become visible on read, past `OBSD_APPEND_FLUSH_ROWS`, and at rotation. |
| `OBSD_APPEND_FLUSH_ROWS` | `65536` | Rows buffered per signal before the appenders flush (at least 1). A smaller value saves little memory and costs log ingest (measured in the November 2026 rounds). |
| `OBSD_OTLP_EXP_HISTOGRAMS` | `classic` | How OTLP exponential histograms are stored. `classic`: `_bucket`, `_sum` and `_count` series. `native`: native histograms, as Prometheus stores them ([details](query-languages.md)). Any other value stops the server at start-up. Set it on the ingesters in split mode. |
| `OBSD_METRICS_HOT_MAX_BYTES` | `ingest.hot_max_bytes` | Go only: generation-size trigger for the metrics signal only. A larger value amortises the metrics flush sort/Parquet/commit cost; 16 MiB measured best on the 512 MiB benchmark profile. The hot buffer still grows in memory, so this is a memory-throughput trade. |
| `OBSD_HOT_BACKLOG_MAX_BYTES` | 8 × `ingest.hot_max_bytes` | Limit on hot data that was rotated for a lake flush but is not committed yet. It grows while flushes fail (object store, catalog or Redis unavailable). Past it, writes get 503 with `Retry-After` (gRPC `Unavailable`) instead of growing memory until DuckDB fails. `0` turns the limit off. `obsd_hot_backlog_bytes` shows the current value. |
| `OBSD_DISK_MIN_FREE_BYTES` | 5 % of the volume, at most 1 GiB | Free space on each volume with the WAL, local Parquet files or a catalog file below which writes get 503 with `Retry-After`. Queries, flushes and retention go on, and writes come back once a tenth more than this is free. The space also has to hold what is flushed meanwhile. `0`: never refuse. |
| `OBSD_TRACES_HOT_MAX_BYTES` | `ingest.hot_max_bytes` | Generation-size trigger for the traces signal only. Each flush has a fixed cost of about 25–40 ms (DuckLake commit, a new file, rotation), and at 8 MB a span generation holds only about 20k spans, so span ingest flushes back to back. 16–64 MB cut 400k-span ingest time by 10–15% on a workstation; on a VPS 32 MB gave +5% spans/s for about +150 MiB peak memory in a 512 MiB container, so the default stays. Same memory trade as above. |

## Queries and caching

| Variable | Default | Meaning |
|:---|:---|:---|
| `OBSD_RESULTS_CACHE_BYTES` | `16777216` (16 MiB) | Size of the in-process PromQL range-query results cache. `0` disables it. With Redis, only `0` matters (it disables the cache). |
| `OBSD_RESULTS_CACHE_LATE` | `5m` | Lateness bound. Cached points are never newer than `now − bound`. Writes with samples older than the bound mark their series, and results that contain those series are recomputed. |
| `OBSD_REDIS_ADDR` | unset | Redis `host:port` for split deployments, set on every ingester and querier. Queriers keep cache entries there, and ingesters publish late-write marks. Without it, a split querier runs no cache, because it cannot see the ingesters' late writes. Standalone ignores it and uses the in-process cache. Run Redis with `maxmemory` and `maxmemory-policy volatile-lru`. Redis is also on the write path for late samples: an ingester publishes their marks before the rows reach a querier or the lake. While Redis is unreachable, queries over those rows fail and flushes carrying them retry (bounded by `OBSD_HOT_BACKLOG_MAX_BYTES`). The ingester retries the marks every second; `obsd_late_marks_pending` shows how many wait. On-time writes do not need Redis. |
| `OBSD_REDIS_PASSWORD_FILE` | unset | File with the Valkey password, also for `OBSD_WAL_REDIS_ADDR`. Read for every new connection, so a new password needs no restart. |
| `OBSD_REDIS_USERNAME` | unset | Valkey ACL user; needs a password. Unset: the default user. |
| `OBSD_REDIS_TLS` | `off` | `on`: connect to Valkey with TLS (1.2 or later) and check its certificate against the host name in the address. |
| `OBSD_REDIS_TLS_CA_FILE` | the system's CAs | PEM file with the CA of the Valkey certificate. |
| `OBSD_REDIS_TLS_CERT_FILE`, `OBSD_REDIS_TLS_KEY_FILE` | unset | Client certificate. Valkey asks for one unless it runs with `tls-auth-clients no`. |
| `OBSD_DUCKSTREAM` | `on` | Go only: `on` or `off`. `off` makes the grouped-rate scan use Arrow instead of the streaming C scan. The streaming scan is active only with the pinned duckdb-go version. |
| `OBSD_QUERY_PRIORITY` | `off` | `on`: while a query runs, at most one write fewer than there are CPUs (at least one) is processed at a time; others wait. Dashboards answer faster when ingest uses all CPUs; past what the machine can take, ingest is about 5% slower ([measurements](perf-0.4.0.md#step-6-query-priority)). For nodes with both the `ingest` and `query` roles. |
| `OBSD_TAIL_MAX_CONNECTIONS` | `10` | Open live tail connections (`/loki/api/v1/tail`) per process; further ones get 429. Each runs one log query a second. `0`: no live tail. |

## Split mode

| Variable | Default | Meaning |
|:---|:---|:---|
| `OBSD_INGESTER_URLS` | unset | Querier only (`query` role without `ingest`): comma-separated base URLs of every ingester. The querier then reads their unflushed hot data through `POST /internal/v1/hot`, so freshness is tens of milliseconds instead of the flush interval. Used as static fallback when Valkey discovery (`obsd:ingesters`) has no registered entries. |
| `OBSD_ADVERTISE_URL` | unset | Ingester only: internal `http(s)://host:port` base URL advertised by this ingester in Valkey (`obsd:ingesters`) for dynamic querier discovery. |
| `OBSD_NODE_ID` | random 16-hex (or local WAL `node` file) | Optional explicit node identifier used in cluster leases and logs. |
| `OBSD_LEASE_HEARTBEAT` | `500ms` | Ingester only: interval between cluster lease renewals in Valkey (`>= 100ms`, whole milliseconds). |
| `OBSD_LEASE_TTL` | `2s` | Cluster lease expiration window without a heartbeat before an ingester is classified as orphaned (`>= 300ms` and `>= 3 * OBSD_LEASE_HEARTBEAT`, whole milliseconds). |
| `OBSD_PEER_FORWARD` | `on` | Ingester only: `on` or `off`. When `on` and Valkey discovery is active, ingesters shard writes across healthy peers by consistent hash with automatic local fallback. |
| `OBSD_PEER_FORWARD_TIMEOUT` | `750ms` | Ingester only: per-request HTTP timeout for `/internal/v1/ingest/*` peer forwarding (`>= 1ms`, whole milliseconds). After a failure the ingester writes the sub-batch locally only if it wins the sub-batch's Valkey claim; if the peer holds the claim for this long again, the write fails with `503` and the client retries. |
| `OBSD_HOT_GRACE` | `5s` | Ingester only: how long flushed generations stay readable for queriers that pinned an older lake version. A querier older than that gets a 409 and retries on a newer snapshot. |
| `OBSD_HOT_READ_TIMEOUT` | `2s` | Querier only: per-ingester HTTP timeout for `POST /internal/v1/hot` when reading unflushed hot data in parallel (`>= 1ms`, whole milliseconds). |
| `OBSD_HOT_READ_WAIT` | `3s` | Querier only: total budget to wait and retry (exponential backoff) when an ingester is unreachable or `orphaned` while another ingester takes over its Valkey WAL (`0` disables wait-and-retry, whole milliseconds). |
| `OBSD_HOT_READ_STRICT` | `off` | Querier only: `on` fails the query if any ingester's hot buffer remains unreachable after `OBSD_HOT_READ_WAIT`; `off` returns partial results with a warning in the API response. |

## Server

| Variable | Default | Meaning |
|:---|:---|:---|
| `OBSD_ADMIN_LISTEN` | unset | Address of a second HTTP listener, such as `:9091`, that takes the [admin routes](configuration.md#admin-listener) away from the main one. Unset, the main listener serves them. |
| `OBSD_TLS_CERT_FILE`, `OBSD_TLS_KEY_FILE` | unset | PEM certificate (with its chain) and key. Set together, they turn on [TLS](configuration.md#tls) on every listener except pprof. |
| `OBSD_TLS_CA_FILE` | unset | PEM certificates that this node trusts, besides the system's, when it calls other obsd nodes. Read at start. |
| `OBSD_READ_TOKEN_FILE`, `OBSD_WRITE_TOKEN_FILE`, `OBSD_ADMIN_TOKEN_FILE` | unset | Files of [bearer tokens](configuration.md#tokens). Setting any of them turns tokens on for every route except the health checks. |
| `OBSD_HTTP_READ_TIMEOUT` | `2m` | Time a client gets to send a whole HTTP request, body included, on every HTTP listener. It stops a client from holding a connection by sending a body slowly. `0` turns it off. Responses have no write timeout; `query.timeout` bounds query work. |
| `OBSD_SCRAPE_CONFIG` | unset | Path to a Prometheus-compatible YAML file (`scrape_configs`, `remote_write`, `global`). Required for `-roles scrape` and `-roles agent`; optional on `ingest` nodes to enable embedded exporter scraping. |
| `OBSD_RULE_CONFIG` | unset | Path to a Prometheus-compatible YAML file (`rule_files`, `alerting.alertmanagers`, `remote_write`, `global`). Required for `-roles rule`. |
| `OBSD_RULE_LOG_FILES` | unset | Rule files with [LogQL expressions](configuration.md#alerts-on-logs): comma-separated paths or patterns, relative to the directory of `OBSD_RULE_CONFIG`. |
| `OBSD_RULE_QUERY_URL` | unset | Remote Prometheus HTTP API base URL queried by `-roles rule` (required for standalone `-roles rule`; optional override when combined with `query`). |
| `OBSD_RULE_EXTERNAL_URL` | `http://localhost:9090` | External URL included in Alertmanager notifications sent by the ruler. |
| `OBSD_RULE_TENANT` | `auth.default_tenant` | Tenant ID used by the ruler for rule queries and recording rule writes. |
| `OBSD_RULE_FOR_GRACE` | `10m` | After a restart, an alert that was close to firing waits at least this long, so that data can arrive first. An alert with a shorter `for:` starts its wait again. `0s`: always go on where the wait stopped. |
| `OBSD_RULE_OUTAGE_TOLERANCE` | `1h` | Longest time without the ruler after which the wait of an alert still goes on. |
| `OBSD_SPAN_METRICS` | `off` | `on`: count the stored spans and write them as [span metrics](configuration.md#span-metrics). Acts on nodes with the `ingest` role. |
| `OBSD_SPAN_METRICS_INTERVAL` | `15s` | Time between two writes of the span metrics, at least `1s`. |
| `OBSD_SPAN_METRICS_LIMIT` | `1000` | Combinations of service, span name, kind and status counted per tenant and node. Each is 20 series. Spans past the limit count under one series with `otel_metric_overflow="true"`. |

## Diagnostics and experiments

| Variable | Default | Meaning |
|:---|:---|:---|
| `OBSD_PPROF_ADDR` | unset | Profiling listener address, such as `127.0.0.1:6060`, serving `net/http/pprof`. |
| `OBSD_MUTEX_PROFILE_RATE` | unset (off) | Go only: `runtime.SetMutexProfileFraction` at startup. `1` records every contention event; a larger rate samples one in n. Both profiles are empty until armed, and arming has a CPU cost, so leave it off outside measurement runs. |
| `OBSD_BLOCK_PROFILE_RATE` | unset (off) | Go only: `runtime.SetBlockProfileRate`, in nanoseconds, at startup. `1` records every blocking event. Needed for `/debug/pprof/block` to return samples. |
| `OBSD_DUCKDB_SETTINGS` | unset | Go only: extra DuckDB settings, `name=value;name=value`, applied at startup. Names must match `[a-z_]+`, and values are quoted. Meant for experiments such as `allocator_flush_threshold`. |

## Benchmark harness only

| Variable | Meaning |
|:---|:---|
| `OBS_MODES_IMAGE` | Image for `deploy/compose/docker-compose.modes.yml` (default `obsd:modes`). |
| `OBSD_CPUS` | CPU limit per obsd container in the modes compose (default 2; 6 matches the native stack's total). |

## Validation

Every `OBSD_*` server variable is read at start-up, for every role, by
`internal/envvar`. An empty variable means the default; a bad value stops
the process with one message form: `OBSD_NAME="value": want …`.

- `OBSD_APPEND_LAG`, `OBSD_HOT_GRACE`, `OBSD_HOT_READ_TIMEOUT`,
  `OBSD_HOT_READ_WAIT`, `OBSD_LEASE_HEARTBEAT`, `OBSD_LEASE_TTL`,
  `OBSD_PEER_FORWARD_TIMEOUT` and `OBSD_RESULTS_CACHE_LATE` take Go
  durations in whole milliseconds (`OBSD_HOT_READ_TIMEOUT`,
  `OBSD_PEER_FORWARD_TIMEOUT` and `OBSD_RESULTS_CACHE_LATE` at least `1ms`,
  `OBSD_LEASE_HEARTBEAT` at least `100ms`,
  `OBSD_LEASE_TTL >= 3 * OBSD_LEASE_HEARTBEAT`).
  The accepted forms are in `test/fixtures/runtime-duration.txt` and
  `test/fixtures/cache-options.txt`.
- Byte sizes (`OBSD_*_HOT_MAX_BYTES`, `OBSD_HOT_BACKLOG_MAX_BYTES`) take a
  count or a unit, as in the config file (`64MB`).
  `OBSD_RESULTS_CACHE_BYTES` takes a plain count.
- Choices (`OBSD_WAL_BACKEND`, `OBSD_WAL_SYNC`, `OBSD_OTLP_EXP_HISTOGRAMS`,
  `OBSD_DUCKSTREAM`, `OBSD_HOT_READ_STRICT`, `OBSD_PEER_FORWARD`) accept
  only their listed values.
- **Set the same `OBSD_RESULTS_CACHE_LATE` on every ingester and
  querier.** Validation cannot detect differences across processes, and
  mismatched values can make shared cached results stale.

YAML environment expansion follows Go's `os.ExpandEnv`, including special
variable names and malformed braces. The test cases are in
`test/fixtures/env-expansion.txt`; the rename policy is in
[naming and compatibility](naming.md).
