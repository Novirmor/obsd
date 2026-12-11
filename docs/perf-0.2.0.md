# 0.2.0 performance measurements

**Status:** dated report (2026-12-08 to 2026-12-10). It keeps the numbers it
measured; later builds get their own report. Section 5 (2026-12-10) follows
up the traces regression of section 2. Isolated trace-ingest trials do not
pin it on this round: both builds have the same median, and both have
occasional stalls.

The 0.2.0 [CHANGELOG](../CHANGELOG.md) entries cite these numbers. They come
from three kinds of measurement, all on one workstation (AMD Ryzen AI 7 PRO
350, 16 vCPU, Debian 13, `powersave` governor), not on the VPS behind the
0.1.0 scoreboard:

1. Go microbenchmarks, `benchstat` over `-count 10`.
2. Balanced end-to-end A/B with `test/perf/modes.py`: 6 passes, rotated
   order, `--no-results-cache`.
3. The `full` scoreboard profile (obsd against Prometheus, Loki and Jaeger),
   3 trials, results cache on.

## 1. Microbenchmarks

Each row compares the commit before an optimization with the commit after
it (`n=10`, all `p=0.000`). The rows marked *rerun* were measured again on
2026-12-10 against the 0.2.0 code, because the round's own run was too
noisy to judge: `LokiConvert` and `SpanConvert` there read about 5× slower,
which the rerun does not reproduce.

| Benchmark | sec/op | B/op | allocs/op |
|---|---:|---:|---:|
| `DecodeRemoteWrite` (RW 1.0 wire decoder) | −40.92% | −76.98% | −95.22% |
| `RateSeriesIndex` | −94.43% | −82.22% | −99.61% |
| `GroupedRateLarge` (rerun, `665900e^` → 0.2.0) | −5.75% | −21.30% | −43.57% |
| `Append` (Arrow buffer pool) | −16.70% | −8.23% | ≈ 0 |
| `AppendParallel` | ~ (no significant change) | −25.82% | ≈ 0 |
| `MarkLate/Local/all_late` | −62.73% | −100% | −100% |
| `MarkLate/Local/on_time` | **+125.93%** (0.40 → 0.90 µs) | 0 | 0 |
| `DetectLevel` | −98.31% | −85.71% | −100% |
| `DecodeLokiJSON` | −45.15% | −11.08% | −24.97% |
| `LokiConvert` (rerun, `d7e6828^` → 0.2.0) | −53.98% | −26.29% | −59.39% |
| `SpanConvert` (rerun, `d7e6828^` → 0.2.0) | −17.34% | −16.63% | −27.77% |

## 2. End-to-end A/B of the allocation round

Images `obsd:perf-main` (base) and `obsd:perf-final` (new). The images no
longer exist. According to merge `3493781`, they are `main` before and
after the seven allocation commits. The RW 1.0 decoder was already in both
images. Medians over 6 passes, with min and max:

| Phase | Measure | Base | New | Change |
|---|---|---:|---:|---:|
| 2000 series | metrics ingest (samples/s) | 1,099k [1,085k–1,119k] | 1,145k [1,126k–1,184k] | **+4.2%** |
| 2000 series | logs ingest (lines/s) | 454k [413k–561k] | 504k [437k–541k] | **+11.1%** |
| 2000 series | traces ingest (spans/s) | 261k [254k–336k] | 229k [183k–263k] | **−12.3%** |
| 200 series | metrics ingest | 926k [763k–1,060k] | 928k [805k–945k] | +0.3% |
| 200 series | logs ingest | 1,135k [500k–1,507k] | 968k [460k–1,760k] | −14.7% (noise) |
| 200 series | traces ingest | 633k [511k–674k] | 549k [425k–841k] | −13.3% (noise) |
| mixed | all panels, median (ms) | 58.8 | 54.9 | −6.6% |
| mixed | log count, median (ms) | 39.6 | 25.7 | −35.0% |
| query-2000 | working set (MiB) | 426 | 349 | −18.0% |
| query-200 | working set (MiB) | 288 | 312 | +8.3% |
| write-200 | working set (MiB) | 262 | 291 | +10.8% |
| peak | working set (MiB) | 454 | 465 | +2.3% |

For latencies and memory, lower is better.

- **Traces at 2000 series:** the new image was slower than the base in all
  6 passes. In passes 2 and 5 the gap is within 1%, in the other four it
  is 14–39%. This looks like a real regression. The microbenchmarks above
  do not explain it, and it has not been bisected.
- **The 200-series rows are noise:** each image spans a factor of 2 to 3
  between passes.

Per pass, traces ingest at 2000 series (spans/s):

| Pass | 1 | 2 | 3 | 4 | 5 | 6 |
|---|---:|---:|---:|---:|---:|---:|
| Base | 297,648 | 265,037 | 254,160 | 255,299 | 257,276 | 336,423 |
| New | 243,895 | 262,931 | 183,036 | 213,936 | 256,303 | 206,203 |

## 3. End-to-end A/B of the RW 1.0 decoder

A separate 6-pass A/B (2026-12-08) is too noisy to support any end-to-end
claim. Metrics ingest at 200 series spans 67k to 878k samples/s within one
image. The 0.2.0 notes cite only the microbenchmarks for this change. An
earlier draft cited −8.5% peak working set from this run; that figure was
dropped.

## 4. Scoreboard: obsd against the native stack

Profile `full`, 3 trials per setup in rotated order, 2 CPU and 512 MiB per
container, build `3493781`, results cache on (the native stack has none):

| Metric | Native | Standalone | Split |
|---|---:|---:|---:|
| Mixed dashboard p95, all panels | 34 ms | 151 ms | 210 ms |

This is the same harness as the VPS scoreboard, but it ran on the
workstation. Do not compare its numbers with the 0.1.0 VPS results.

## 5. Update 2026-12-10: the traces regression in isolation

Trials with `test/perf` `-write-shape spans-unique`:

- 400,000 spans from 4 writers into an empty standalone store.
- `docker-compose.modes.yml` limits: 2 CPU, 512 MiB, `GOMEMLIMIT` 96 MiB,
  DuckDB `memory_limit` 192 MB.
- A fresh volume per trial, images in alternating order, the same
  workstation (CPU governor `powersave`).

Spans per second, by series:

| Series | Image | Trials | Below 130k | Median |
|---|---|---:|---:|---:|
| 1 | `9e31075` (before the round) | 10 | 0 | 151,430 |
| 1 | 0.2.0 | 10 | 3 | 154,041 |
| 2 | 0.2.0 | 10 | 4 | 146,080 |
| 2 | 0.2.0 without the Arrow buffer pool | 10 | 0 | 149,045 |
| 3 | 0.2.0 | 10 | 5 | 121,625 |
| 3 | without the pool, clean build | 10 | 3 | 146,452 |
| 4 | `9e31075` | 10 | 1 | 145,754 |
| 4 | without the pool | 10 | 2 | 145,927 |
| 5 | `9e31075` | 12 | 1 | 148,689 |
| 5 | 0.2.0 | 12 | 0 | 153,412 |

- **The fast trials are equally fast** in every build, at 145k to 165k
  spans/s.
- **Every build sometimes stalls**, to between a third and two thirds of
  that. The stalls cluster in time: one series hits both images, the next
  hits neither.
- **CPU profile of a stalled trial:** about twice the CPU of a fast one,
  spent in the lake flushes during ingest (`flushLoop` → `flushTable`, DuckDB
  and libc) and in Arrow materialization.
- **What the per-trial metrics in series 5 rule out:** DuckDB spill, GC
  CPU, flush count, peak DuckDB memory and backlog. None of them separates
  stalled trials from fast ones.
- **Removing the Arrow buffer pool** looked like the fix after series 2. The
  clean build in series 3 and 4 stalled as well, so the change was not
  kept.

Verdict: this host does not resolve the traces regression. The stall rate
leans towards 0.2.0 (12 of 42 trials against 2 of 32 for `9e31075`). Its
clustering in time points at the host, and the medians do not differ.
Settling it needs the VPS A/B ([`perf-ab`](../.agents/skills/perf-ab/SKILL.md)).
