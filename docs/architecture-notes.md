# Architectural notes: bets, risks and open questions

Written 2026-11-29, after a research round over the VictoriaMetrics
stack. The notes cover obsd itself, with VictoriaMetrics only as a point
of comparison. They come from reading the tree, with no new measurements:
the numbers below come from the development record, and each "should" is
an opinion for you to challenge. Performance items still go through the
[AGENTS.md](../AGENTS.md#performance-and-vps) rules.

## 1. DuckLake is the load-bearing dependency

The storage model rests on DuckLake. One transactional flush,
query-visible snapshots, and "a query pins one snapshot and adds exactly
the hot generations it does not contain" all depend on its maintenance
calls (`ducklake_merge_adjacent_files`, `ducklake_rewrite_data_files`,
snapshots expiry and cleanup), its change feed, and three catalog
implementations (DuckDB file, SQLite, Postgres). The R2 regression came
from the cost of `ducklake_snapshot_changes` in the change feed. That
cost belongs to DuckLake, and it shows the risk: obsd inherits the
maturity of a young project.

Position: accept the risk and manage it. Pin the DuckDB/DuckLake
versions and keep `internal/store` thin and covered by crash tests (it
is). The fallback of plain Parquet plus a reimplemented catalog exists
only on paper, and the maintenance calls tie obsd to DuckLake as much as
they set it apart. Revisit if DuckLake development stalls or its
semantics move.

## 2. Two query engines in one binary

Classic PromQL compiles to SQL; native-histogram queries run on the
embedded Prometheus engine. Both paths pass 661/661. Any future PromQL
feature that touches native histograms now needs two implementations,
and the shared-memory bug in [lessons learned](lessons-learned.md)
item 31 shows what that duality costs.

The decision is open. Either native histograms move into the SQL
compiler, which is hard because of bucket/span semantics inside windowed
aggregations, or we keep the embedded engine as permanent infrastructure
with its own memory budget and rules. Putting the choice off costs time
and money too.

## 3. The hot buffer shares one DuckDB with ingest and queries

The hot buffer is a set of in-memory DuckDB tables. Appends, flush
commits and queries all cross the same engine: cgo, MVCC, catalog
transactions. That shared engine explains the two weakest numbers at the
start of the November rounds, dashboards during max-rate ingest (152 ms
standalone / 129 ms split vs 40 ms native) and ACK p95.

The mitigations so far live on the Go side: write groups, Dict map
columns, `Derive` for `metric_name`. They are the right first step,
since the November rounds showed headroom in the current model. If the
R3 rounds plateau, the bigger refactor is Go-side columnar buffers,
zero-copy Arrow registration per query, and materializing into DuckDB on
demand. That decouples the append rate from the query engine. It is
expensive, so it waits until the cheap options are used up.

## 4. ACK p95 looks like cadence, not per-row cost

At the start of the November rounds, the logs and spans ACK p95 sat at
34/44 ms. That magnitude suggests a sum of periods rather than per-row
work: the WAL batch sync (~10 ms with the default `OBSD_WAL_SYNC=batch`),
the write-group coalescing window, and the appender tick, with each
request waiting for its own timer. If profiling (`test/perf/profile.py`)
confirms that, adaptive windows can fix the scheduling at a fraction of
the cost of the §3 refactor. Measure this first: of the open questions
in the ingest path, it has the best ratio of payoff to effort.

## 5. The cross-signal join stays invisible to users

`logs.trace_id/span_id` join `spans.trace_id` in one engine. A native
stack cannot answer that in one query, and the join is the main
advantage of the design. Through the three byte-compatible APIs, though,
a Grafana user sees three datasources. The join shows up only in small
places (span-metrics and debug-SQL ideas).

Worth considering: expose the join on purpose. A read-only SQL surface
over stable views, behind auth, would give users something a metrics
vendor cannot copy without rebuilding obsd. The cost is a frozen public
schema, so expose views with a versioned contract and keep raw tables
private. A cheap first check: see whether the Grafana provisioning in
`examples/` enables trace-to-logs on the Jaeger datasource. Logs already
carry the `trace_id` field.

## 6. Split mode costs more than it gains

Split needs Postgres, S3, Redis, the Arrow hot-read path, late marks and
the change feed. It is the most complex subsystem in the project and the
source of the R2 regression. Against standalone it gains +14% metrics
ingest and steadier dashboards during ingest, and it costs ~3× the idle
memory and four more services.

Rule of thumb for this deployment: treat split as insurance. Each feature
must work in standalone first. Let split-only bugs push the team to keep
shrinking that surface.

## 7. What to protect as contracts

- **Write→visible ≈ 20 ms.** Few systems offer this: VictoriaMetrics
  exposes a 30 s `latencyOffset` by default. Measure any change that
  threatens freshness (caching layers, hot fan-out in split) against it.
  The target belongs in an e2e gate as well as in benchmark tables.
- **The WAL contract.** Acknowledged writes survive SIGKILL, and the
  torn-tail and committed-segment tests prove it. Durability sets obsd
  apart, so keep those tests in the gate.
- **The snapshot discipline.** Race tests around flush commits and crash
  tests around replay make the risky bets (DuckLake, one shared engine)
  safe enough to hold. Extend them with each new feature that touches
  flush or replay.

## Status of these notes

Nothing here is scheduled. §2, §3 and §5 need decisions at some point;
§4 needs one cheap measurement. Scheduled work lives in the
[roadmap](roadmap.md).
