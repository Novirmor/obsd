# Performance round plan

**Status:** proposed, 2026-12-23. Not started. Results go to
[perf-0.4.0.md](perf-0.4.0.md).

## Goal

Keep dashboards fast while ingest is heavy, and spend less CPU per unit of
work. Measured with `task perf:steady` (2 CPU, 512 MiB):

| Metric | 0.3.0 | Now | Target |
|---|---:|---:|---:|
| Dashboard median, fixed rate (ms) | 23.5 | 22.7 | 19 |
| Dashboard p95, fixed rate (ms) | 35.8 | 34.6 | 29 |
| CPU for the same work (s) | 23.8 | 23.4 | 20.5 |
| Dashboard p95 near saturation | not measured | not measured | set in step 0 |

The targets are estimates from the shares below, not promises.

## Where the CPU goes

One 12 s profile under the fixed rate, `0aa2196`:

| Part | Share |
|---|---:|
| DuckDB worker threads, not attributed to a caller | 30.9% |
| Queries: execution on the calling thread | 14.5% |
| Queries: parsing and planning, planned twice | 13.7% |
| Flush | 8.6% |
| Remote-write decoding | 8.4% |
| WAL and append loops | 7.9% |
| Queries: taking a snapshot (`Acquire`) | 5.1% |
| Metrics writer | 3.5% |
| Everything else | 7.4% |

- **About 19% is spent before a query reads any data:** parsing, planning
  and `Acquire`, of which 3.7 points make buffered rows visible.
- **Trace queries use 20.7% of all CPU,** more than PromQL (9.7%) and LogQL
  (4.6%) together. They are three of the five panels.

## Steps

| # | Step | Touches | Share it can cut | Risk |
|---|---|---|---:|---|
| 0 | **Measure near saturation.** Give `perf:steady` a rate factor and find the highest rate the container sustains. Name the DuckDB worker functions. | test tools | none | none |
| 1 | **Decode a known series once.** Look up the raw label bytes of a series in a bounded cache and reuse its labels and id. Half of the decoding time is label lookups today. | `internal/ingest` | 11.9% | low |
| 2 | **Shorter SQL.** Remove repeated text and columns from the generated statements. | `internal/query` | 13.7% | low |
| 3 | **Cheaper `Acquire`.** Skip the appender flush when nothing was written since the last one; keep the lake version in memory where this process is the only writer. | `internal/store` | 5.1% | medium: exactly-once reads |
| 4 | **Trace search.** Find what the second span scan reads that it does not need. | `internal/query/traces` | 20.7% | medium |
| 5 | **Flush.** Split its cost into sort, write and commit; reduce the largest. | `internal/store` | 8.6% plus worker threads | high: durability |
| 6 | **Reserve CPU for queries,** only if p95 near saturation still misses its target: limit concurrent ingest work while queries run. | ingest path | none, moves it | lowers the maximum ingest rate |
| 7 | **Confirm on a VPS.** | none | none | costs money; needs the maintainer's OK |

The share is the whole part a step works on; a step removes some of it.

## Rules

- One change per commit. Each is measured alone against the build before it:
  `task perf:steady`, 4 passes, nothing else running.
- **Keep** a change that is better in every pass in median or CPU, with no
  worse p95 and no higher peak memory. **Otherwise revert it** and record
  the numbers.
- Every kept change passes the suites the `verify` skill names. Steps 3 and
  5 also need split, Redis, HA and the crash tests.
- **Stop** when the targets are met, or after two steps in a row that gain
  nothing.

## Already measured, not repeated

Larger or smaller hot buffer, lighter compression, a flush that yields to
queries, skipping the driver's prepare, trace search as a shared CTE or as
two statements ([numbers](perf-0.4.0.md)); PGO
([lessons learned](lessons-learned.md)).
