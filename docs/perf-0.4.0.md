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

## Whole-process profile

`task perf:sysprofile`, one run per scenario, 2 CPU and 512 MiB, obsd run
natively under `perf` with DuckDB frames named. The rate is a multiple of the
fixed rate above. One run each, so small differences mean nothing.

| Scenario | Wall (s) | CPU (s) | Disk written (MB) | Peak RSS (MB) |
|---|---:|---:|---:|---:|
| Write, 4x | 20.6 | 35.6 | 957 | 462 |
| Write 4x with a dashboard | 21.9 | 42.5 | 880 | 564 |
| Fixed rate with a dashboard | 20.6 | 23.7 | 339 | 507 |
| Dashboard alone | 15.0 | 10.0 | 0 | 551 |
| Compaction after the write | 2.5 | 3.6 | 41 | 557 |
| Start after SIGKILL, 233,200 rows in the WAL | 0.6 | 0.6 | not measured | not measured |

Peak RSS includes mapped file pages. At 4x with a dashboard both CPUs are full
and the dashboard takes 87 ms in the median, 163 ms at p95.

Share of CPU by work:

| Work | Write 4x | 4x + dashboard | Fixed + dashboard |
|---|---:|---:|---:|
| Flush: sorting | 19.8% | 20.0% | 6.8% |
| Flush: Parquet encoding and writing | 13.4% | 10.6% | 5.1% |
| Remote-write decoding | 9.5% | 9.6% | 3.6% |
| Metrics writer: series id and cache | 4.5% | 5.1% | 2.2% |
| WAL | 6.4% | 4.6% | 2.5% |
| Appending to the hot tables | 2.7% | 2.8% | 1.8% |
| SQL parsing and planning | 3.9% | 2.4% | 5.3% |
| Reading Parquet | 0.2% | 3.8% | 9.2% |
| DuckLake commit and catalog | 1.4% | 1.9% | 3.8% |
| Other DuckDB work, not split further | 21.3% | 22.1% | 38.7% |
| Everything else | 16.9% | 17.1% | 21.0% |

- **The WAL writes nearly everything that reaches the disk.** The fixed-rate
  run writes 339 MB with it and 6 MB without it. The records are about
  163 MB; syncing every 10 ms doubles that on btrfs.
- **Sorting is the largest named cost of ingest.** The flush sorts by
  two text columns that hardly vary. Sorting by one precomputed series rank
  gives the same row order: 87 against 143 ms with one metric name, 76 against
  117 ms with 200 (600,000 rows, medians of 9, in process).
- **A dashboard alone spends about 28% on fixed work:** parsing and
  planning 15.0%, executor set-up and tear-down 8.4%, DuckLake metadata 4.2%.
- **Locks do not matter:** 0.16 s of contention in 22 s.
- **The Go heap is 24 MB.** The remaining private memory, about 290 MB of
  314 MB, is outside it, mostly DuckDB.
- **Start-up after a crash and compaction need no work.**
- **Not covered:** split mode and the query plan of each panel.

## Round results

`task perf:steady --factor 4` (both CPUs full), 4 passes, each step against
the build before it:

| Step | Median (ms) | p95 (ms) | CPU (s) | Verdict |
|---|---:|---:|---:|---|
| 1. Sort the flush by series rank | 90.2 → 81.4 | 185.1 → 153.3 | 42.9 → 41.6 | kept: better in every pass |

The first pass of step 1's reference was disturbed (57 s of CPU). Without it
the reference p95 is 167 to 181 ms per pass, against 153 to 156 ms.

Steps 2 to 5 were compared in one rotation of four builds, each adding one
step to the build before it. Trials in which other programs used the CPU were
repeated (`--disturbed`).

Both CPUs full (`--factor 4`), 4 passes:

| Build | Median (ms) | p95 (ms) | CPU (s) | Verdict |
|---|---:|---:|---:|---|
| step 1 | 85.1 | 177.5 | 44.2 | reference |
| + 2. Decode a known series once | 78.3 | 156.8 | 41.2 | kept: better in every pass |
| + 3. Compressed WAL | 77.2 | 150.1 | 41.1 | latency unchanged, judged by disk below |
| + 4, 5. Read only the needed columns | 76.6 | 159.2 | 41.3 | no difference at this load |

Fixed rate (`--factor 1`), 4 passes:

| Build | Median (ms) | p95 (ms) | CPU (s) | Log count (ms) | Traces by service (ms) |
|---|---:|---:|---:|---:|---:|
| step 1 | 23.3 | 35.8 | 23.4 | 15.4 | 21.9 |
| + 2 | 23.1 | 35.2 | 22.4 | 15.7 | 22.0 |
| + 3 | 23.2 | 35.9 | 22.4 | 15.3 | 22.0 |
| + 4, 5 | 22.6 | 34.8 | 22.4 | 14.4 | 20.6 |

**Steps 4 and 5 were kept on narrower evidence than the plan's rule.** Over
all panels they are not better in every pass. They are for the log count and
the search by service, in all four passes of the fixed rate. Trace searches by
span or event tag and metric rates did not change.

`task perf:sysprofile`, step 1 against steps 1 to 5, one run each:

| Metric | Step 1 | Steps 1 to 5 |
|---|---:|---:|
| Disk written at the fixed rate (MB) | 344 | 239 |
| Bytes passed to `write` at the fixed rate (MB) | 170 | 80 |
| Write at 4x the fixed rate, CPU (s) | 42.6 | 30.6 |
| Write at 4x the fixed rate, disk written (MB) | 918 | 567 |
| Peak memory at the fixed rate (MB) | 483 | 479 |
| Start after a crash (s, 5 runs) | 0.61 to 0.71 | 0.66 to 0.96 |

The 0.96 s start did not repeat: the other four were 0.66 to 0.71 s.

**Against the targets:** none is met. The dashboard median at the fixed rate
is 22.6 ms (target 19), the p95 at full load about 150 to 160 ms (target 110),
the disk 239 MB (target 150) and the write CPU 30.6 s (target 28). The disk
still writes three times the bytes obsd hands to it, so the size of the
records is no longer the main cost there.

Two more ideas for step 4 were dropped: keeping the snapshot lookup prepared
saves only about 0.2 ms per query, and skipping clean buffers when a query
makes its writes visible is what the code already does.

### Step 6: query priority

`OBSD_QUERY_PRIORITY=on` lets writes use all but one CPU while a query runs.
`task perf:steady`, standalone on 2 CPUs, 4 passes, against the same build
without it (the build includes the 0.5.0 features and deep log paging):

| Load | Median (ms) | p95 (ms) | CPU (s) | Time to write the data (s) |
|---|---:|---:|---:|---:|
| Fixed rate (`--factor 1`) | 22.6 → 22.6 | 34.8 → 34.5 | 22.1 → 22.0 | no change |
| Both CPUs full (`--factor 4`) | 65.6 → 57.1 | 129.2 → 98.4 | 41.0 → 41.0 | 20.7 → 21.2 |
| Past the limit (`--factor 8`) | 76.8 → 72.7 | 180.9 → 145.7 | 72.0 → 79.6 | 38.1 → 40.0 |

With both CPUs full the median is better in every pass, and the p95 in three of
four; the reference p95 varied between 100 and 157 ms. A first trial of the same
idea gave 144.9 → 108.1 ms. Past the limit the p95 is better in every pass. The
target of 110 ms at full load is met with it on.

The cost is ingest past what the machine can take: about 5% slower by the mean
of the passes, with about 10% more CPU. It is therefore off by default. With
many CPUs the effect is smaller, since only one is kept free; that was not
measured, nor was split mode, where queriers have their own CPUs.
