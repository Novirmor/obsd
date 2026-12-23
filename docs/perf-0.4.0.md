# 0.4.0 performance measurements

**Status:** dated report, started 2026-12-23. It keeps the numbers it
measured.

Same workstation as [perf-0.3.0.md](perf-0.3.0.md). The numbers here come
from `task perf:steady`: a fixed ingest rate (200,000 samples, 10,000 log
lines and 5,000 spans per second), 2 CPU and 512 MiB, results cache off, and
a dashboard that queries one panel after another, about 460 queries per pass.
Passes of one build differ by about 3%, against about 30% for the mixed
phase of `task perf:ab`.

| Change | Passes | Median (ms) | p95 (ms) | CPU (s) | Verdict |
|---|---:|---:|---:|---:|---|
| 0.3.0 | 4 | 23.5 | 35.8 | 23.8 | reference |
| One transaction per read query | 4 | 22.7 | 34.6 | 23.4 | kept: faster in every pass |

Experiments against the kept build, each with its own reference run:

| Experiment | Passes | Median (ms) | p95 (ms) | CPU (s) | Verdict |
|---|---:|---:|---:|---:|---|
| Reference | 3 | 22.9 | 34.8 | 23.2 | |
| Snappy instead of zstd level 1 | 3 | 22.6 | 35.1 | 23.5 | no change |
| `ingest.hot_max_bytes` 32 MB instead of 8 MB | 3 | 26.0 | 46.3 | 22.9 | slower queries for 2% less CPU |
| Reference | 2 | 22.7 | 35.2 | 23.4 | |
| `ingest.hot_max_bytes` 4 MB instead of 8 MB | 2 | 22.5 | 35.4 | 24.8 | 6% more CPU, no faster |

- **The 8 MB hot buffer stays.** A larger one makes queries scan more
  unflushed rows; a smaller one flushes more often.
- **Compression is not where the flush spends its CPU.**

Two ideas lost in the older mixed phase (6 passes, noisy): a 32 MB metrics
buffer (median 61.9 against 49.5 ms), and a flush that waits up to 300 ms for
running queries (50.3 against 49.5 ms).

## Ideas measured and dropped

Medians of 40 to 80 runs against small lakes, in process, without ingest:

| Idea | Result |
|---|---|
| Skip the driver's prepare step, so DuckDB plans a query once | 0 to 7% faster, not stable; needs access to the driver's private connection |
| Trace search with one shared source CTE | 15.1 against 14.1 ms: slower |
| Trace search as two statements | about 16 against 14.1 ms: slower |
| `parquet_metadata_cache` | 10.2 against 11.1 ms in one run; not followed up |

Parsing SQL costs about 0.2 ms per 1,000 characters, 3.5% of all CPU under
the steady load. Shorter generated SQL is worth a try before anything that
changes the plan.
