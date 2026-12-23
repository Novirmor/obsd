# 0.3.0 performance measurements

**Status:** dated report (2026-12-23). It keeps the numbers it measured.

All numbers come from one workstation (AMD Ryzen AI 7 PRO 350, 16 vCPU,
Debian 13) with a desktop session running. Run-to-run spread there is about
±30%, so they show direction only. The VPS scoreboard was not run for this
release.

## 1. Log label queries

`BenchmarkLabelNames`, 2,000 streams and 2M lines in the lake, one run each:

| Build | Time per query |
|---|---:|
| 0.2.1 (`1f89cf5`), 5 iterations | 247 ms |
| 0.3.0, 20 iterations, the first with an empty cache | 25 ms |

## 2. 0.2.1 against 0.2.0

0.2.1 updated DuckDB and other dependencies without a measurement. Balanced
A/B with `task perf:ab`: 6 passes, rotated order, results cache off, 2 CPU
and 512 MiB per container.

| Metric (median) | 0.2.0 | 0.2.1 | Change |
|---|---:|---:|---:|
| Metrics ingest, 2,000 series (samples/s) | 946,701 | 1,027,752 | +8.6% |
| Logs ingest, 2,000 series (lines/s) | 423,614 | 487,945 | +15.2% |
| Traces ingest, 2,000 series (spans/s) | 212,139 | 250,894 | +18.3% |
| Grouped rate, 2,000 series (ms) | 100.5 | 101.3 | +0.7% |
| Mixed dashboard, all panels (ms) | 81.0 | 60.9 | −24.8% |
| Paced dashboard, all panels (ms) | 39.5 | 40.9 | +3.5% |
| Peak working set (MiB) | 411 | 450 | +9.5% |

**Verdict: no measurable change.** Every difference is inside the spread
between passes. The mixed median per pass was 43 to 148 ms for 0.2.0 and 37
to 87 ms for 0.2.1, and 0.2.1 lost passes 3 and 6. Peak memory per pass was
255 to 456 MiB against 368 to 492 MiB: worth a look in the next VPS run.

## 3. Where mixed-dashboard latency comes from

The mixed phase reads a dashboard while three signals are written as fast as
they are accepted. A throwaway build logged, for each query, the wait for
the hot-buffer lock, the flush that makes buffered rows visible, the lookup
of the lake version, and the rest of the query. 3 passes each with 2 and 6
CPUs; DuckDB kept 2 threads in both.

Medians (p95) in ms; 9 to 38 queries per cell, so the p95 is rough:

| Stage, mixed phase | Metrics, 2 CPU | Metrics, 6 CPU | Traces, 2 CPU | Traces, 6 CPU |
|---|---:|---:|---:|---:|
| Lock wait | 0.0 (18.7) | 0.0 (10.8) | 0.0 (0.0) | 0.0 (0.0) |
| Make rows visible | 2.9 (51.3) | 2.7 (10.5) | 0.0 (4.0) | 0.0 (0.0) |
| Lake version | 1.9 (12.1) | 1.2 (1.7) | 1.7 (10.2) | 1.3 (2.3) |
| Run the query | 67.4 (96.3) | 44.8 (58.1) | 62.5 (94.7) | 32.3 (44.1) |

| Client latency, all panels | 2 CPU | 6 CPU |
|---|---:|---:|
| Mixed, median (p95) | 65.0 (109.2) | 36.2 (60.1) |
| Paced, median (p95) | 41.6 (68.1) | 41.5 (69.3) |

- **Most of the time is the query itself, slowed by ingest taking the CPU.**
  Tripling the CPU limit nearly halves mixed latency, while the paced
  dashboard, which leaves CPU free, does not change.
- **Locks are not the main cost.** The lock wait and the flush before a read
  are near zero in the median and only show in the metrics tail.
- **Next step to try:** reserve CPU for queries while ingest runs at full
  rate, or lower the CPU cost per ingested row. Reducing locking would not
  move the median.
