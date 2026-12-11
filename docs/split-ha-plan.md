# Split Multi-Ingester and High Availability Plan

**Status:** Implemented (Phases 1–5 on branch `feat/split-multi-ingester-ha`, 2026-12-06).

## 1. Goal and non-goals

Today in split mode (`-roles query` separated from `-roles ingest`), only the
stateless `query` tier scales horizontally (`1..N`). The `ingest` tier runs as
a single writer with a local-disk WAL: losing that node interrupts writes and
strands or loses up to one flush interval (`5–15 s`) of unflushed hot data.

This plan turns split mode into a horizontally scalable (`1..K` ingesters,
`1..N` queriers) and highly available architecture with the following targets:

1. **Zero data loss on complete ingester node + local NVMe destruction** for
   all acknowledged writes (assuming Valkey, Postgres and S3 remain healthy).
2. **Continuous write availability** behind any standard L4/L7 load balancer,
   with no separate mandatory distributor binary.
3. **Gap-free query continuity across ingester crashes** via fast orphan WAL
   takeover and bounded wait-and-retry on queriers, falling back cleanly when
   the retry budget expires.
4. **`1×` Parquet storage and zero query-time row deduplication** across
   metrics, logs and traces.
5. **Backward compatibility** with standalone mode, the YAML config contract
   (`-print-config`), the DuckLake table schemas, and static
   `OBSD_INGESTER_URLS` setups without Valkey discovery.

**Non-goals for this milestone:**

- Multi-region active-active replication across independent DuckLake catalogs.
- Eliminating Postgres or S3 as single logical dependencies (use HA Postgres
  such as RDS Multi-AZ / Patroni, replicated Valkey, and standard multi-AZ
  object storage).

---

## 2. Architectural insight: why obsd does not need `RF=2/3` Parquet replication

Systems built around 2-hour in-memory TSDB blocks (Cortex, Mimir, Loki) must
replicate every write across `RF=3` ingesters and deduplicate samples on every
query, because an ingester crash would otherwise lose two hours of data.

obsd flushes hot generations to DuckLake (Parquet on S3 + snapshot commit in
Postgres) every **5–15 seconds** (or `hot_max_bytes`). Everything older than
one flush window is already durable and shared in the lake. Only the **last
`0–15 s` tail** lives outside the lake.

Furthermore, obsd's read-consistency model in `internal/store` is **already
coordination-free across `K` independent ingesters**:

- **Snapshot + hot union (`snapshot.go`, `flush.go`, `remotehot.go`):**
  A querier pins one DuckLake snapshot version `V`. Each ingester tags its own
  flush transaction with a random commit token (`flush-<hex>`) and resolves its
  exact `snapshot_id` from `ducklake_snapshot_changes WHERE snapshot_id > pre
  AND commit_message = token`, tolerating interleaved commits from other
  ingesters. While an ingester's `tx.Commit()` is in flight (`s.committing`),
  its `pinHotSnapshot` holds `/internal/v1/hot` readers for a few milliseconds
  until `g.flushedAt` is recorded. Every ingester independently answers with
  `g.flushedAt == 0 || g.flushedAt > V`, giving the exact disjoint union:
  `lake@V ∪ hot(I_1 > V) ∪ … ∪ hot(I_k > V)` with zero distributed locks and
  zero cross-ingester clock synchronization.
- **Per-node WAL commit watermarks (`wal_segments.go`):**
  `commit_extra_info` records `"wal:<node>:<seg>,..."` and filters recovery by
  `LIKE 'wal:<node>:%'`, so distinct node IDs never collide in the catalog.
- **Multi-writer series index (`seriesindex.go`):**
  `advanceLocal` checks `snap == pre+1` and falls back to the DuckLake change
  feed (`ducklake_table_insertions`) whenever another writer committed in
  between.
- **Atomic late-write cache invalidation (`late_redis.go`):**
  `markScript` uses a single Valkey `INCR obsd:late:seq` inside Lua so sequence
  numbers remain strictly monotonic across any number of ingesters.
- **Per-series point ordering (`grouped_rate.go`, `promstorage.go`):**
  Query paths sort points per `series_id` by timestamp when `UNION ALL` parts
  arrive unsorted.

Because the read model is **placement-independent** (any ingester may flush any
subset of rows and queriers union all of them accurately), we can separate
**durability** (shared 15-second WAL in Valkey + orphan takeover) from
**locality** (consistent-hash peer forwarding with automatic local fallback).

### 2.1 Measured risk-spike baseline (2026-12-05)

Before implementation, two risks were benchmarked against live `postgres:17` and
replicated `valkey:8.1` (`primary + replica`):

1. **DuckLake concurrent multi-writer flushes (`K = 1, 2, 4, 8` barrier-synced
   writers to the same series, logs and spans):**
   - **180 / 180 (`100%`) first-attempt commits succeeded** (`0` transaction
     conflicts, `0` unreferenced orphan `.parquet` files, `100%` row integrity;
     `K=4` `p50=179ms / p95=476ms`, `K=8` `p50=316ms / p95=769ms`).
   - **1 Compactor + 4 concurrent flushers:** `14/14` compactions and `32/32`
     writer flushes succeeded with `0` conflicts.
   - **2 simultaneous compactors (no leader lock):** immediate DuckLake commit
     conflict (`Transaction conflict - attempting to compact file with index
     "0"`), confirming that a **compactor leader lock is mandatory**.
   - **Latent `s.committing` stall (`flush.go` + `remotehot.go`):** if a
     transient error leaves `s.unresolved != nil`, `s.committing` remains `true`
     until the next flush tick (`15s`), causing `pinHotSnapshot` to time out
     after `5s` (`flush commit still in flight`) on every hot read. Immediate
     `resolveCommit` after a commit error closes this window.
2. **Valkey WAL throughput, latency and memory footprint:**
   - At `49 KiB` write groups (`2,000` samples) across `12` concurrent streams
     (`4 ingesters × 3 signals`), `valkey-single` measured `p50 = 377 µs` at
     **`62.2 M samples/s` (`1.48 GiB/s`)**, and `valkey-wait-1` (`WAIT 1` with a
     live replica) measured `p50 = 466 µs` at **`14.7 M samples/s`** — `45×`
     above a single ingester's CPU ceiling (`0.32 M/s`).
   - Uncompressed `encodeBatch` records for a `15s` window at `320k samples/s`
     (`4.8M` samples = `114.5 MiB`) consumed **`+130.7 MiB`** of Valkey memory
     (`100%` reclaimed by `DEL`). Because the legacy split Compose stack used
     `--maxmemory 64mb`, **Valkey WAL records must be S2-compressed**
     (`github.com/klauspost/compress/s2`, already in `go.mod`, reducing footprint
     `3–5×`) and split Valkey deployments must size `maxmemory >= 256mb`.

---

## 3. System architecture

```mermaid
flowchart TD
    Clients["Scrapers / OTel / Alloy"] --> LB["Standard L4/L7 Load Balancer"]
    LB --> I1["Ingester 1 (ingest,compact)"]
    LB --> I2["Ingester 2 (ingest,compact)"]
    LB --> IK["Ingester K (ingest,compact)"]

    I1 <-->|"Consistent-hash peer forward\n(local fallback on peer failure)"| I2
    I2 <--> IK

    I1 -->|"WAL segments + heartbeat lease\n+ late marks + NH metric names"| VK[("Valkey\n(shared 15s WAL & registry)")]
    I2 --> VK
    IK --> VK

    I1 -->|"Parquet + snapshot commit\n(5-15s flush)"| Lake[("DuckLake\n(Postgres catalog + S3 Parquet)")]
    I2 --> Lake
    IK --> Lake

    Q1["Querier 1..N (query)"] -->|"1. Pin snapshot V"| Lake
    Q1 -->|"2. Discover ingesters & NH names\n+ results cache"| VK
    Q1 -->|"3. Parallel Arrow IPC /internal/v1/hot\n(wait-and-retry 2-3s on takeover)"| I1
    Q1 --> I2
    Q1 --> IK
```

---

## 4. Detailed design

### 4.1 Valkey key layout and `volatile-lru` safety invariant

Split deployments configure Valkey with `maxmemory` and
`maxmemory-policy volatile-lru` ([environment.md](environment.md)) so query
results-cache entries (which carry a TTL) are evicted under memory pressure.

> [!IMPORTANT]
> **No-TTL invariant for WAL and coordination keys:**
> Keys holding WAL records, active ingester registrations, late-write marks, or
> histogram metric names **must never set `EXPIRE` / `PX`**. Under
> `volatile-lru`, Valkey never evicts keys without a TTL. Lease liveness is
> tracked via timestamps produced by Valkey's own clock (`redis.call('TIME')`
> inside Lua scripts) rather than key expiration, eliminating both `volatile-lru`
> eviction hazards and host NTP clock-skew bugs.

| Key | Type | TTL | Purpose |
|:---|:---|:---|:---|
| `obsd:ingesters` | Hash (`node_id` → JSON) | **None** (`HDEL` only after drain or WAL takeover) | Active and orphaned ingesters: `{url, state, beat_ms, owner, takeover_until_ms, epoch}`. |
| `obsd:wal:<node>:segs` | Set (`<signal>:<seg>`) | **None** (`SREM` / `DEL` after lake commit) | Index of uncommitted WAL segments owned by `<node>`. |
| `obsd:wal:<node>:<signal>:<seg>` | List (`RPUSH` binary records) | **None** (`DEL` after lake commit) | Framed `encodeBatch` records (length + CRC-32C + payload) for one hot generation segment. |
| `obsd:hist:seq` | String (int64) | **None** | Monotonic version bumped whenever a new native-histogram metric name is registered. |
| `obsd:hist:names` | Set (`<tenant>\x00<metric>`) | **None** | Unflushed/known native-histogram `(tenant, metric)` pairs across all ingesters. |
| `obsd:compact:leader` | Hash (`owner`, `until_ms`, `epoch`) | **None** (Lua `TIME` lease) | Singleton lease ensuring at most one node runs `Compact` and `ApplyRetention` at a time. |

If Valkey reaches `maxmemory` even after evicting all volatile cache entries
and returns `OOM` on a WAL `RPUSH`, the ingester fails the write request with
HTTP `503` + `Retry-After` (gRPC `Unavailable`) — never acknowledging
un-persisted data. High-throughput deployments may optionally point WAL/cluster
coordination at a dedicated Valkey instance via `OBSD_WAL_REDIS_ADDR` (defaulting
to `OBSD_REDIS_ADDR`).

### 4.2 Ingester registration, discovery and lifecycle

Each ingester process uses a unique `node_id` (16-hex random ID at startup, or
`OBSD_NODE_ID` when explicitly pinned) and advertises its internal base URL
(`OBSD_ADVERTISE_URL`, e.g. `http://10.0.1.14:9090`).

1. **Startup & heartbeat:**
   On startup, the ingester executes a Lua heartbeat script every `500ms`
   (`OBSD_LEASE_HEARTBEAT`, lease validity `OBSD_LEASE_TTL` = `2s`):
   - Reads Valkey server time `now_ms` via `redis.call('TIME')`.
   - Writes `HSET obsd:ingesters <node_id> {"url": ..., "state": "active", "beat_ms": now_ms, ...}`
     unless `<node_id>` was already fenced out by a takeover (`epoch` check).
   - If fenced out (e.g. after a long GC/network freeze exceeding `OBSD_LEASE_TTL`
     where another node already started taking over its WAL), the ingester stops
     accepting writes, rotates to a fresh `node_id` (discarding any already
     taken-over WAL refs), and re-registers cleanly so no segment is ever
     committed twice by two nodes concurrently.
2. **Graceful shutdown (`Close`):**
   - Marks `state = "draining"` in `obsd:ingesters` (peers stop forwarding new
     batches to it; `/ready` returns `503` so the external LB drains it, while
     `/internal/v1/hot` continues serving hot reads).
   - Waits for accepted requests (`s.admission`), runs a final `Flush(ctx)` to
     DuckLake, deletes its remaining `obsd:wal:<node_id>:*` keys, and removes
     itself with `HDEL obsd:ingesters <node_id>`.
3. **Querier discovery:**
   - When `OBSD_REDIS_ADDR` is set and `obsd:ingesters` is non-empty (or
     `OBSD_INGESTER_URLS` is unset), queriers read `obsd:ingesters` + Valkey
     `TIME` (cached in-process for `250ms`, invalidated immediately on any hot
     read error).
   - Every entry in `obsd:ingesters` is classified as either:
     - **healthy** (`now_ms - beat_ms <= lease_ttl_ms`): queried via
       `POST /internal/v1/hot`; or
     - **orphaned / taking over** (`now_ms - beat_ms > lease_ttl_ms`): still
       holds uncommitted WAL in Valkey until a survivor finishes takeover and
       executes `HDEL obsd:ingesters <dead_node>`.
   - Because `<dead_node>` stays in `obsd:ingesters` until its WAL rows are
     committed to DuckLake, **there is zero visibility gap** between lease
     expiration and WAL replay completion.
   - When `OBSD_REDIS_ADDR` is unset, queriers continue using static
     `OBSD_INGESTER_URLS` unchanged.

### 4.3 Shared Valkey WAL and exact-once orphan takeover

#### Normal write and flush path (`OBSD_WAL_BACKEND`)

- `OBSD_WAL_BACKEND` accepts `auto` (default), `local`, `redis`, or `off`:
  - `auto` selects `local`. (Until 2026-12-09 it selected `redis` on a
    `postgres` catalog with Valkey configured; that silently moved the WAL of
    every 0.1 split deployment into a non-persistent Valkey, so the shared
    WAL is now opt-in with `redis`.)
  - Switching a node from a local WAL to `redis` first flushes the rows
    replayed from the local segments, so they are in the lake before those
    segments are removed.
- In `redis` mode, `signalBuf`'s write-group syncer encodes each coalesced
  batch using the existing framed record format, compresses the payload with S2
  (`klauspost/compress/s2`, tagged in the record header so local and compressed
  frames share one decoder), and appends it to Valkey via pipelined
  `SADD obsd:wal:<node>:segs <signal>:<seg>` +
  `RPUSH obsd:wal:<node>:<signal>:<seg> <record>` **before** unblocking client
  ACKs. Split Valkey configs set `--maxmemory >= 256mb` to leave ample headroom
  for both the `15s` compressed WAL tail and `volatile-lru` cache entries.
  - When `OBSD_WAL_REDIS_WAIT_REPLICAS` > `0` (for primary+replica Valkey), the
    pipeline appends `WAIT <replicas> <timeout_ms>` before ACK.
- Generation rotation advances `<seg>` (`00000001`, `00000002`, …) and attaches
  the closed segment names to `g.walSegs`, identical to local WAL segments.
- After `Flush()` commits `g` to DuckLake with `commit_extra_info =
  "wal:<node>:<seg>,..."`, the ingester deletes the committed Valkey segment
  lists (`DEL` + `SREM`). Valkey therefore holds **at most ~15 seconds** of
  compact binary records per active ingester.

#### Orphan takeover protocol (exact-once under cascading crashes)

Every active ingester runs a lightweight takeover watcher every `500ms`:

1. **Claim:** If `obsd:ingesters` contains `<dead_node>` with
   `now_ms - beat_ms > lease_ttl_ms` and `now_ms > takeover_until_ms`, a
   survivor atomically claims it via Lua (`epoch = epoch + 1`,
   `owner = <my_node>`, `takeover_until_ms = now_ms + 10000`).
2. **Check catalog watermarks:** The survivor queries DuckLake
   `committedSegments(ctx, s.DB, dead_node)` (`LIKE 'wal:<dead_node>:%'`) to
   obtain the exact set of segments `<dead_node>` (or a previous crashed
   takeover attempt) already committed to the lake.
3. **Replay uncommitted segments directly into a lake commit:**
   - Lists `SMEMBERS obsd:wal:<dead_node>:segs`.
   - Any segment already present in `committedSegments` is immediately deleted
     from Valkey (`DEL` + `SREM`).
   - Remaining uncommitted segments are fetched (`LRANGE 0 -1`), verified with
     CRC-32C, decoded via `decodeBatch`, loaded into temporary recovery tables
     on the survivor's DuckDB connection, and committed to DuckLake in one
     transaction carrying `commit_extra_info = "wal:<dead_node>:<segs>"` (plus
     publishing any late-write marks and NH metric names).
4. **Cleanup & release:**
   - Deletes all `obsd:wal:<dead_node>:*` keys.
   - Atomically removes `<dead_node>` from `obsd:ingesters` via Lua **iff**
     `epoch` still matches.

**Why this is strictly exact-once:** If the survivor crashes *after* the
DuckLake `tx.Commit()` in step 3 but *before* step 4 cleans up Valkey, the next
survivor runs step 2, sees `"wal:<dead_node>:<segs>"` already committed in
DuckLake's Postgres catalog, skips re-inserting every committed segment, deletes
the leftover Valkey keys, and removes `<dead_node>` from `obsd:ingesters`.

### 4.4 Consistent-hash peer forwarding with local-write fallback

To avoid `K×` duplicate daily rows in `metrics_series`, keep `max_active_series`
accurate, and preserve Parquet sort-key locality (`SortBy` in `schema.go`)
without requiring a dedicated distributor deployment:

1. **Consistent-hash ring:**
   Every ingester builds an in-memory ring (128 virtual nodes per healthy
   `"active"` ingester from `obsd:ingesters`, hashed with `xxhash64`).
2. **Sharding keys (aligned with DuckLake `SortBy`):**
   - **Metrics:** `xxhash64(tenant_id, series_id)` — every time series maps to
     one owner (`1×` `metrics_series`, `MetricsWriter.known` hit rate ~100%, no
     single-metric hot-spotting even when one metric holds 80% of series).
   - **Logs:** `xxhash64(tenant_id, stream_id)` — keeps stream label
     dictionaries tight per ingester.
   - **Traces:** `xxhash64(tenant_id, trace_id)` — routes all spans of a
     distributed trace from every microservice to the **same** ingester so they
     flush into the same Parquet file with tight `trace_id` min/max zone maps.
3. **Single-hop internal forwarding:**
   - External requests arriving at any ingester from the L4/L7 load balancer
     are split into `local` and `per-peer` sub-batches.
   - Peer sub-batches are sent in parallel over persistent HTTP/2 / keep-alive
     connections to `POST /internal/v1/ingest/{metrics,logs,traces}` with header
     `X-Obsd-Peer-Forward: 1` and a short timeout (`OBSD_PEER_FORWARD_TIMEOUT`,
     default `750ms`).
   - Requests carrying `X-Obsd-Peer-Forward: 1` are **never** re-forwarded
     (guaranteed at-most-one hop, loop-free even when ring views briefly differ).
4. **Placement-independent local fallback:**
   - If forwarding to a peer fails (connection error, timeout, or HTTP `503`
     draining — but *not* `4xx` validation/limit rejection or local backlog
     exhaustion), the receiving ingester **writes that sub-batch locally** into
     its own WAL and hot buffer.
   - Each sub-batch carries a claim id (`X-Obsd-Forward-Id`). The peer sets
     `obsd:fwd:<id>` with `SET NX` before writing and marks it done after; the
     origin falls back only if its own `SET NX` on that key wins. If the peer
     holds the claim past the forward timeout, the request fails with `503`
     and the client retries it, instead of risking a duplicate. (Until
     2026-12-10 a timeout always fell back, so a peer that wrote the rows but
     answered late made them land twice.)
   - Because queriers union hot buffers across all ingesters, local fallback
     preserves 100% read/write correctness with zero client-visible `5xx`
     errors during rolling restarts, autoscaling, or sudden node death.

### 4.5 Querier parallel fan-out, wait-and-retry, and partial fallback

`(*Snapshot).remoteParts` in `internal/store/remotehot.go` changes in three
ways:

1. **Parallel Arrow IPC fan-out:**
   Replace the sequential loop over `remotes` with bounded parallel fetches
   (`errgroup`), reducing hot-read wall time from $\sum_{i=1}^K \text{RTT}_i$
   to $\max_i \text{RTT}_i$, using a dedicated per-request timeout
   (`OBSD_HOT_READ_TIMEOUT`, default `2s`, replacing the global `30s` client
   timeout). Streamed Arrow batches are materialized into DuckDB under a
   connection/mutex discipline that stays safe under concurrent goroutines.
2. **Bounded wait-and-retry during takeover (`OBSD_HOT_READ_WAIT`, default `3s`):**
   At `Acquire` / hot-read time, if either:
   - `obsd:ingesters` contains an orphaned node (`now_ms - beat_ms >
     lease_ttl_ms` — WAL takeover in flight), or
   - a `POST /internal/v1/hot` request fails with a transport error, `5xx`, or
     timeout (triggering an immediate `obsd:ingesters` refresh),
   the querier sleeps with short exponential backoff (`100ms → 200ms → 250ms`)
   up to `OBSD_HOT_READ_WAIT` until the dead node is removed from
   `obsd:ingesters`, then **re-pins a fresh DuckLake snapshot (`Acquire`)** and
   re-runs the hot fetch. Once takeover commits (~`1.5–2.5 s` after crash), the
   retried query sees the recovered rows in `lake@V'` and returns **100%
   complete results**.
3. **Post-budget fallback (`OBSD_HOT_READ_STRICT`):**
   If an ingester remains unreachable and un-recovered past
   `OBSD_HOT_READ_WAIT` (for example, prolonged network partition):
   - `OBSD_HOT_READ_STRICT=off` (default): query executes over `lake@V` plus
     all healthy ingesters, increments `obsd_hot_read_partial_total`, and
     surfaces a standard warning (`"partial hot read: N ingester(s) unreachable"`
     in Prometheus HTTP API `warnings`, response header `X-Obsd-Warning` on
     Loki/Jaeger).
   - `OBSD_HOT_READ_STRICT=on`: query fails with an execution error (`500`/`503`).

### 4.6 Fast DuckLake commit conflict retry and compactor singleton

1. **Optimistic commit conflict retry (`internal/store/flush.go`):**
   DuckLake's Postgres catalog uses snapshot optimistic concurrency. When two
   ingesters call `tx.Commit()` simultaneously, one transaction aborts with a
   conflict error. Today, `commitFlushGens` parks *any* commit failure in
   `s.unresolved` until the next periodic flush tick (up to `15s`).
   - **Change:** Immediately after a `tx.Commit()` error, call
     `s.resolveCommit(ctx)` to verify whether the commit token actually landed.
     If it did not land, retry the flush commit up to `5` times with random
     jitter (`40ms..300ms`), and stagger each ingester's periodic flush ticker
     with random startup jitter (`0..flush_interval`) so synchronized waves do
     not form.
2. **Compactor & retention leader election (`internal/store/maintenance.go`):**
   Multiple nodes running `-roles ingest,compact` must not execute
   `ducklake_merge_adjacent_files`, `DELETE` retention, or
   `ducklake_expire_snapshots` concurrently.
   - **Change:** Guard `Compact` and `ApplyRetention` with a leader lease:
     - When Valkey is configured: Lua lease on `obsd:compact:leader` (`60s`
       duration using Valkey `TIME`, renewed every `15s` while maintenance runs).
     - When Valkey is not configured on a Postgres catalog: session-scoped
       `pg_try_advisory_lock` on the Postgres catalog.
   - Non-leader nodes skip the maintenance tick cleanly. Any surviving node
     automatically takes over compaction if the leader stops.

### 4.7 Unflushed native-histogram routing in split mode

Today `NoteHistogramMetric(tenant, name)` updates only the ingester's in-memory
`seriesIndex`, so a split querier learns about a brand-new native-histogram
metric only after its first lake flush (`0–15 s`).

- **Change:** When Valkey is active, `NoteHistogramMetric` asynchronously adds
  new `(tenant, metric)` pairs once per process to `obsd:hist:names` and bumps
  `obsd:hist:seq` (Lua script: `if SADD == 1 then INCR obsd:hist:seq`).
- On queriers, `HistogramMetricNames` compares its cached `histSeq` against
  `GET obsd:hist:seq` (pipelined / cached briefly) and reloads `SMEMBERS
  obsd:hist:names` only when `obsd:hist:seq` advances — zero extra payload on
  steady-state queries and instant routing to `execProm` for unflushed NH
  metrics.

---

## 5. New environment variables

Following [AGENTS.md](../AGENTS.md) and [naming.md](naming.md), the YAML config
and `-print-config` output stay untouched. All new runtime knobs use `OBSD_*`
and are validated at startup through `internal/envvar`:

| Variable | Default | Meaning |
|:---|:---|:---|
| `OBSD_ADVERTISE_URL` | unset | Internal `http://host:port` base URL advertised by an ingester in Valkey for querier hot reads and peer forwarding. Required for dynamic Valkey discovery and peer forwarding; if unset, ingester runs without Valkey registration. |
| `OBSD_NODE_ID` | random 16-hex per start (or persisted local WAL `node` file in `local` mode) | Optional explicit node identifier for logs and metrics; automatically rotated if fenced out after a lease expiry. |
| `OBSD_WAL_BACKEND` | `auto` | `auto` (= `local`), `local`, `redis` (shared Valkey WAL, opt-in), or `off`. |
| `OBSD_WAL_REDIS_ADDR` | `OBSD_REDIS_ADDR` | Optional dedicated Valkey `host:port` for WAL segments and cluster leases, isolating durability traffic from `volatile-lru` results caching. |
| `OBSD_WAL_REDIS_WAIT_REPLICAS` | `0` | When `> 0`, appends Valkey `WAIT <n> 1000` before write ACK so WAL records reach `n` Valkey replicas before acknowledgement. |
| `OBSD_LEASE_HEARTBEAT` | `500ms` | Interval between ingester lease renewals in Valkey (`>= 100ms`). |
| `OBSD_LEASE_TTL` | `2s` | Time without a heartbeat before an ingester is treated as orphaned and eligible for WAL takeover (`>= 3 × OBSD_LEASE_HEARTBEAT`). |
| `OBSD_PEER_FORWARD` | `on` | `on` or `off`. When `on` and Valkey discovery is active, ingesters shard writes across healthy peers by consistent hash with local fallback. |
| `OBSD_PEER_FORWARD_TIMEOUT` | `750ms` | Per-request timeout for `/internal/v1/ingest/*` peer forwarding before falling back to local ingest. |
| `OBSD_HOT_READ_TIMEOUT` | `2s` | Per-ingester HTTP timeout for `POST /internal/v1/hot` on queriers. |
| `OBSD_HOT_READ_WAIT` | `3s` | Maximum time a querier waits and retries while an orphaned ingester's Valkey WAL is being taken over (`0` disables waiting). |
| `OBSD_HOT_READ_STRICT` | `off` | `off` returns `lake` + healthy ingesters with API `warnings` if `OBSD_HOT_READ_WAIT` expires; `on` fails the query. |

---

## 6. Observability (self-metrics)

New Prometheus metrics exposed on `/metrics`:

- `obsd_cluster_ingesters{state="active|draining|orphaned"}` — ingester counts
  observed in Valkey.
- `obsd_wal_takeovers_total{result="ok|error"}` and
  `obsd_wal_takeover_rows_total{signal="metrics|logs|traces"}` — orphan WAL
  recovery activity.
- `obsd_peer_forward_requests_total{signal,result="ok|local_fallback|error"}` —
  peer-routing throughput and local fallback activations.
- `obsd_hot_read_retries_total` and `obsd_hot_read_partial_total` — querier
  wait-and-retry recoveries and degraded partial responses.
- `obsd_flush_conflicts_total` — DuckLake optimistic commit retries resolved
  without stalling until the next flush interval.

---

## 7. Phased implementation plan

Each phase lands as focused commits on `feat/split-multi-ingester-ha` keeping
`task check` (`L1 + L2`) green at every step:

### Phase 1 — Multi-writer DuckLake & parallel hot reads

- Immediate `resolveCommit` + jittered retry (`40–300 ms`, up to 5 attempts) on
  DuckLake `tx.Commit()` conflicts in `internal/store/flush.go`, plus startup
  jitter on periodic flush tickers.
- Compactor singleton lease in `internal/store/maintenance.go` (Valkey Lua lease
  with Postgres advisory-lock fallback).
- Parallel `errgroup` hot-read fan-out + `OBSD_HOT_READ_TIMEOUT` + thread-safe
  Arrow materialization in `internal/store/remotehot.go`.
- Unit and integration tests with 3 concurrent in-process `Store` instances
  flushing to one shared catalog.

### Phase 2 — Valkey cluster registry, discovery & hot NH propagation

- `internal/store/cluster_redis.go`: Lua `TIME`-based registration, heartbeat,
  draining state, fencing epoch, and `obsd:ingesters` reader.
- Dynamic remote discovery in `remotehot.go` (with `OBSD_INGESTER_URLS` static
  fallback).
- `obsd:hist:seq` / `obsd:hist:names` propagation in `seriesindex.go` so brand-new
  native-histogram metrics route to `execProm` on split queriers before their
  first lake flush.

### Phase 3 — Valkey shared WAL, exact-once takeover & querier wait-and-retry

- `internal/store/wal_redis.go`: Valkey segment writer (`RPUSH` framed batches,
  optional `WAIT`), post-commit `DEL`/`SREM`, and startup/fencing handling.
- Background takeover loop claiming expired `obsd:ingesters` entries, filtering
  against `committedSegments`, flushing uncommitted records with
  `"wal:<dead_node>:<segs>"`, and cleaning up `obsd:ingesters`.
- Querier wait-and-retry loop (`OBSD_HOT_READ_WAIT`) re-pinning `Acquire` once
  orphan takeover completes, plus `warnings` propagation (`OBSD_HOT_READ_STRICT=off`)
  through Prometheus, Loki and Jaeger handlers.

### Phase 4 — Consistent-hash peer forwarding with local fallback

- `internal/ingest/router.go` + `/internal/v1/ingest/{metrics,logs,traces}`:
  consistent-hash ring over active ingesters (`series_id`, `stream_id`,
  `trace_id`), single-hop `X-Obsd-Peer-Forward: 1` guard, and automatic local
  write fallback on peer failure/draining.

### Phase 5 — Chaos E2E suite, deployment examples & benchmarks

- `test/e2e/multi_ingester_ha_test.go` (new `test:e2e-ha` task wired into `task test:l4`):
  3 ingesters + 2 queriers + Valkey + Postgres + RustFS behind a round-robin
  proxy; continuous metrics (float + native histograms), logs (paged > 5,000
  lines) and traces ingest while `SIGKILL`-ing one ingester mid-stream:
  - Assert **0 failed client writes**.
  - Assert **exact row counts** (0 lost, 0 duplicated across all three signals).
  - Assert **0 failed concurrent read queries** during crash + WAL takeover.
  - Assert `661/661` PromQL and `80/80` Jaeger conformance remain deterministic.
- Update `examples/split` (`docker-compose.yml` scalable to `--scale ingester=2`
  / `3`), `docs/architecture.md`, `docs/environment.md` (all new `OBSD_*`
  variables), `docs/configuration.md` (all new `obsd_*` self-metrics), and
  `README.md` so `tools/checkdocs.py` stays green.
- Run balanced 6-pass A/B benchmark (`test/perf/modes.py --no-results-cache`)
  comparing 1-ingester split vs 2-ingester HA split.
