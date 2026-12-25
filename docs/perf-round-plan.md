# Performance round plan

**Status:** steps 1 to 6 are done (2026-12-24) and kept, step 6 as an option
that is off by default. With it on, the target for the p95 at full load is met;
the others are not. Results are in
[perf-0.4.0.md](perf-0.4.0.md#round-results). The round is closed: the
maintainer decided to skip step 7 (2026-12-25), and the split-mode profile was
not done.

## Goal

Less CPU, disk and latency for the same work, for ingest as well as for
dashboards. Baselines are from [the profile](perf-0.4.0.md#whole-process-profile)
(single runs) and `task perf:steady`:

| Metric | Now | Target |
|---|---:|---:|
| Write at 4x the fixed rate, CPU (s) | 35.6 | 28 |
| Dashboard p95 while both CPUs are full (ms) | 163 | 110 |
| Dashboard median at the fixed rate (ms) | 22.7 | 19 |
| Disk written at the fixed rate (MB) | 339 | 150 |
| Peak memory | | no higher |

The targets are estimates, not promises.

## Steps

| # | Step | Evidence | Risk |
|---|---|---|---|
| 1 | **Sort the flush by a series rank** instead of tenant and metric name text. | 20% of CPU at full load; 35 to 39% faster in a trial, same order | medium: the flush statement |
| 2 | **Decode a known series once:** find its labels and id by the raw label bytes in a bounded cache. | decoding and series ids take 14 to 15% at full load | low |
| 3 | **Smaller WAL:** compress records, which needs a new `walVersion` that still reads the old one. | the WAL is 98% of the bytes written | medium: durability |
| 4 | **Less fixed work per query:** shorter SQL, fewer plan nodes, a cheaper `Acquire`. | about 28% of a dashboard's CPU | low to medium |
| 5 | **Trace search:** read less in the second span scan. | trace queries take more CPU than PromQL and LogQL together | medium |
| 6 | **Reserve CPU for queries,** only if the p95 under full load misses its target. | | lowers the maximum ingest rate |
| 7 | **Confirm on a VPS.** | | skipped by the maintainer (2026-12-25) |

Split mode gets its own profile after step 3.

## Rules

- One change per commit. Each is measured alone against the build before it:
  `task perf:steady`, 4 passes, at the rate the step is about (`--factor 4`
  for ingest), nothing else running.
- **Keep** a change that is better in every pass in median or CPU, with no
  worse p95 and no higher peak memory. **Otherwise revert it** and record
  the numbers.
- Every kept change passes the suites the `verify` skill names. Steps 1 and
  3 also need split, Redis, HA and the crash tests.
- **Stop** when the targets are met, or after two steps in a row that gain
  nothing.

## Already measured, not repeated

Larger or smaller hot buffer, lighter compression, a flush that yields to
queries, skipping the driver's prepare, trace search as a shared CTE or as
two statements ([numbers](perf-0.4.0.md)); PGO
([lessons learned](lessons-learned.md)).
