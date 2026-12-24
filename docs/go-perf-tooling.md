# Go performance tooling and measurement playbook

Status: 2026-11-23. This is the *tooling* companion to
[performance-guidance.md](performance-guidance.md) (Go runtime practices),
[lessons-learned.md](lessons-learned.md) (what was measured, shipped and
rejected) and [environment.md](environment.md) (runtime knobs). It covers what
is pinned, how to run a comparison that survives review, how to profile Go,
cgo and DuckDB, and how the same workflow moves to a bench host
([vps-benchmark-host.md](vps-benchmark-host.md)).

```bash
task tools     # mise install: Go 1.27.4, task, and the tools below
```

| Tool | Version | Why |
|---|---|---|
| gopls | 0.24.0 | Go LSP configured for `-tags=duckdb_arrow` |
| dlv | 1.27.2 | Delve debugger; `dlv attach` on a bench host |
| benchstat | x/perf @ 2026-11-17 | statistical A/B of `go test -bench` output (`task perf:micro-ab`) |
| gops | 0.3.29 | runtime stats, stack dumps, pprof/trace over a local socket |
| govulncheck | 1.9.0 | `task vuln`, including the tagged build |
| hyperfine | 2.0.0 | wall-clock A/B of two binaries (obsgen, CLI runs) |
| golangci-lint | 2.15.0 | perf-focused lint gate (`.golangci.yml`) |

`perf`, `bpftrace`, `fio`, `sysstat` and `valgrind` are OS packages, not mise
tools (they need root; see the VPS doc). `go tool pprof` and `go tool trace`
ship with the toolchain.

`gopls build`/`gopls query` do not exist, and `gopls check` (single file,
experimental) exits 0 even when it prints diagnostics, so it is not a CI gate.
The gate is `task lint` / `task vet`, not the LSP.

## Rules that did not change

The plan's four rules still decide every item; the tooling only makes them
cheaper to follow:

1. **Same-run comparisons only.** This laptop shows ±30% run-to-run variance
   (shared host, `amd-pstate-epp`, governor `powersave` /
   `balance_performance`). Absolute numbers older than the session are
   decoration.
2. **Interleave.** Alternate the two sides so drift hits both; never run 10×A
   then 10×B. `test/perf/benchab.py` and `test/perf/paired.py` do this.
3. **Microbenchmarks find levers, end-to-end runs decide.** Keep an item only
   if it survives `task perf:ab` / `task perf:paired`.
4. **Kill criteria before code.** A perf change with no stated rejection
   threshold is not a result.

## End-to-end A/B: modes.py flags

`test/perf/modes.py` runs the mixed replay in standalone, split or
reference containers. Round 2 adds four knobs for the slow-disk VPS
comparison:

- `--passes N` (default 2). Without `--stage` the historical
  forward/reverse alternation is kept. With `--stage` the passes use a
  balanced Williams rotation (K forward rotations, then K rotations of
  the reversed list), so over a full 2K cycle every build visits every
  position equally often. `OUT/schedule.tsv` records
  `pass position stage image`; the trial directories keep the old
  `PASS-LABEL` layout.
- `--no-results-cache` adds `test/perf/no-results-cache.yml`, which sets
  `OBSD_RESULTS_CACHE_BYTES=0` on the obsd services. Use it for engine
  comparisons; an identical repeat query otherwise returns from the cache
  in ~3 ms.
- `--slow-disk IOPS` writes `OUT/slow-disk.yml` and throttles the
  standalone `/data` volume with Docker
  `blkio_config.device_write_iops` on the host block device behind
  Docker's root (cgroup v2 `io.max`). A static `fsyncprobe` is copied into
  the container and run against `/data`; every pass writes
  `fsyncprobe.tsv` next to its `replay.tsv`.
- `summarize.py` keeps the aggregate rows and adds one ingest row per
  pass with its position in the phase column (`2000 pass 2 pos 1`), so a
  position effect cannot hide inside the median.

Two-pass A/Bs cannot separate a code difference from a position effect:
use `--passes 4` with at least three stages before a verdict. The
scheduler and summary format have a self-test:
`python3 test/perf/test_modes.py`.

Slow-disk calibration on this host (2026-11-26, Docker 29.9.3, backing
device `/dev/dm-0`): `--slow-disk 700` is the setting whose **mean**
fsync is ~5 ms, matching the 5.1 ms VPS volume. The distribution is
bimodal because btrfs does not charge buffered writeback to the
container's cgroup, so io.max only delays the commits that submit
metadata/direct I/O. Two 200-fsync runs on an idle `/data` gave p50
0.53–0.55 ms, mean 5.06–5.54 ms, p99 90.8–90.9 ms, max 91–95 ms; p95
moved between 1.2 and 87 ms because it cuts through the slow mode. Pick
a higher IOPS for a tighter tail, a lower one for a heavier slow mode; do
not read the p50 alone as the disk latency. On a host whose filesystem
supports cgroup writeback (ext4), the same flag throttles the whole
volume and p50 is the right number.



Inventory (all run with `-tags duckdb_arrow`):

| Package | Benchmarks |
|---|---|
| `internal/ingest` | Loki decode, convert, append (200 and 1 600 rows), span convert/append, cross-signal |
| `internal/store` | `Append`, `AppendParallel` (500-row batches) |
| `internal/query/promql` | grouped rate, foreign-series selectivity |
| `internal/query/promql` | `duckstream` tests cover the streaming scan separately |

```bash
task perf:micro -- -bench 'GroupedRate|AppendParallel' -count 20
# -> bench/micro/<timestamp>/raw.txt (bench/ is gitignored)
```

A/B two revisions, uncommitted changes included:

```bash
task perf:micro-ab BASE=origin/main -- --count 10 --bench 'GroupedRate'
# base = a detached git worktree; new = this working tree (tracked + untracked)
# -> bench/micro/ab-<timestamp>/{base.txt,new.txt,benchstat.txt,meta.json}
```

Runtime experiments ride the same harness:

```bash
task perf:micro-ab BASE=HEAD -- --count 10 \
  --new-env GOEXPERIMENT=runtimefreegc \
  --new-env GODEBUG=gctrace=1
```

`meta.json` records both revisions, the benchmark flags, Go version, host,
`nproc`, load average and the CPU governor/EPP, so a result is traceable.

Guidance that matters in practice:

- **`-count 10` minimum, ideally 20.** benchstat uses the median and a
  two-sided Mann–Whitney U test; fewer samples get "need >= 6 samples" warnings
  and no confidence interval. Do not rerun until it reports a difference:
  that is multiple testing.
- **`b.Loop()` in new benchmarks.** It resets/stops the timer around the body
  and keeps arguments/results alive, so the compiler cannot elide the loop. Do
  not mix it with a manual `for i := 0; i < b.N` loop in the same benchmark.
- **`-benchtime=Nx` for fixed work** (replay-shaped benchmarks, short plumbing
  checks). The default `1s` adapts N and can hide cold-start effects.
- **`-cpu 1,2,4`** sweeps GOMAXPROCS; the paired e2e harness is still the
  authority on scaling.
- **Pre-compile for long runs:** `go test -c -tags duckdb_arrow -o /tmp/p.test
  ./internal/store`, then run `/tmp/p.test -test.bench . -test.count 10`. The
  build is not measured and the binary is reusable.
- **cgo/DuckDB traps:** benchmarks share process-global DuckDB state and the
  page cache; the first iteration is not the steady state; `Append` benches
  keep all rows in memory. Run one benchmark binary at a time; an idle host is
  part of the experiment.
- **Exact metrics:** benchstat treats units as noisy by default. Mark a metric
  `assume=exact` in the benchmark-format metadata when it cannot vary (binary
  size, row counts).

## Profiling Go

### Arm the listener

```bash
OBSD_PPROF_ADDR=127.0.0.1:6060 \
OBSD_MUTEX_PROFILE_RATE=1 OBSD_BLOCK_PROFILE_RATE=1 \
./bin/obsd -config deploy/config/local.yaml
```

Mutex and block profiles are **off until armed** (there is no getter; the
rates must be set before the load). Arming costs CPU, so never leave it on in
production. The endpoint is a separate listener, never the API mux, and never
exposed beyond loopback.

### Capture a bundle

```bash
task perf:profile -- --name mixed --seconds 60
# cpu, heap, allocs, goroutine (debug=2), block, mutex, threadcreate,
# goroutineleak (Go 1.27+), trace.out and meta.json under bench/profiles/mixed/
```

The same script works through an SSH tunnel:

```bash
ssh -N -L 6060:127.0.0.1:6060 bench-host &
python3 test/perf/profile.py --addr http://127.0.0.1:6060 --name vps-mixed
```

`test/perf/pproftarget` is a 30-line pprof server used to test the script
without the stack.

### Interactive Flame Graphs, Bundle Analysis & Differential Profiles

`test/perf/flamegraph.py` and `test/perf/analyze.py` generate self-contained
interactive SVG+HTML flame graphs (with subsystem coloring, search, click-to-zoom,
and Flame/Icicle toggle) without Graphviz or external CDNs:

```bash
# Capture a bundle and immediately build the HTML dashboard + flame graphs
uv run --no-project python test/perf/profile.py --name mixed --analyze

# Analyze an existing profile bundle (writes index.html, *.html, *.folded, summary.md)
task perf:analyze DIR=bench/profiles/mixed

# Differential flame graphs comparing two bundles (red = regression, blue = improvement)
task perf:diff-profile OLD=bench/profiles/base NEW=bench/profiles/new

# Render a single .pprof or .folded file
task perf:flame -- --in bench/profiles/mixed/cpu.pprof --out bench/profiles/mixed/cpu.html

# One-shot Go microbenchmark with CPU/mem/mutex/block profiles + flame graphs
task perf:bench-flame PKG=./internal/store BENCH=BenchmarkAppend
```

### Read profiles

`go tool pprof` (flags verified against the pinned toolchain):

```bash
go tool pprof -http=:0 bench/profiles/mixed/cpu.pprof        # flame graph / peek / source
go tool pprof -top -nodecount=30 cpu.pprof                   # text
go tool pprof -list 'groupedRate' cpu.pprof                  # annotated source
go tool pprof -peek 'cgocall' cpu.pprof                      # callers/callees
go tool pprof -diff_base=old/cpu.pprof new/cpu.pprof         # before/after flame graph
go tool pprof -sample_index=alloc_space -http=:0 allocs.pprof
go tool pprof -base=before/heap.pprof after/heap.pprof       # heap growth
```

Useful selectors: `-focus`/`-ignore` (paths), `-tagfocus`/`-tagshow` (labels),
`-nodefraction=0 -edgefraction=0` (show everything, then narrow), `-trim_path`
and `-source_path` (container build paths → this checkout).

**Labels** are the missing lever for the mixed workload: `pprof.Do(ctx,
pprof.Labels("route", "promql_range", "signal", "ingest"), ...)` in the
handlers would let one capture be split by route/signal with `-tagfocus`, at
the cost of a context allocation per request. It is a code change to A/B, not
a config toggle.

**Heap:** `inuse_space` is what is live; `alloc_space`/`alloc_objects` is
churn. Sample rate is 512 KiB by default; `-memprofilerate=1` in a test
records every allocation (slow). Diff snapshots with `-base`, diff code
versions with `-diff_base`.

**goroutineleak (Go 1.27):** `/debug/pprof/goroutineleak` reports goroutines
blocked on primitives that can never unblock (GC-reachability based, so leaks
reachable through globals can be missed). It is in the bundle; `goleak` remains
the test-time check.

### Execution tracer

The tracer answers "where did the time go" for scheduling and blocking, not
CPU attribution: goroutine queues, syscalls, GC, channel/mutex waits. When CPU
profiling is active the `runtime/trace` docs say samples are included as trace
events, but `go tool trace` has no CPU-profile view and `-pprof` only emits
`net`, `sync`, `syscall` and `sched` profiles.

```bash
go test -tags duckdb_arrow -trace=/tmp/trace.out -run TestX ./internal/store
go tool trace /tmp/trace.out                 # localhost-only when given just a port
go tool trace -pprof=sched /tmp/trace.out > sched.pprof   # net|sync|syscall|sched
go tool pprof -http=:0 sched.pprof
```

For a live process use `profile.py` (it fetches `/debug/pprof/trace`) or
`gops trace` if an agent is embedded. `gotraceui` is a faster standalone viewer
for large traces. Overhead is real but far below the old tracer; capture a few
seconds during the phase you care about.

### Runtime traces and metrics

| Knob | Use |
|---|---|
| `GODEBUG=gctrace=1` | per-cycle heap, pause and CPU summary; confirms GC pacing questions |
| `GODEBUG=gcpacertrace=1` | pacer decisions (why GC starts when it does) |
| `GODEBUG=schedtrace=1000` | scheduler state every second; run queue/Ps/steal |
| `GODEBUG=scheddetail=1` | per-P/MS detail with `schedtrace` (huge, short windows) |
| `GODEBUG=inittrace=1` | package init cost at startup |
| `GODEBUG=http2debug=2` | HTTP/2 frames for gRPC/OTLP problems (not perf) |
| `GODEBUG=containermaxprocs`, `updatemaxprocs` | Go 1.25+ container-aware GOMAXPROCS; on by default, `=0` disables |
| `GODEBUG=tracebacklabels` | Go 1.27 adds pprof labels to tracebacks; `=0` opts out |
| `GODEBUG=cgocheck` | `1` (default) = cheap boundary checks, `0` = off (benchmark-only; `cgocheck=2` was removed in Go 1.21; complete checking is the build-time `GOEXPERIMENT=cgocheck2`) |

`runtime/metrics` already feeds `/metrics` (cgo calls, GC CPU, heap objects, GC
cycles, GOMAXPROCS). Keep that curated set; exporting every runtime metric
mostly adds cardinality.

### GOEXPERIMENTs worth an A/B

Go 1.27's baseline (from `internal/buildcfg/exp.go`): `greenteagc`, `jsonv2`,
`sizespecializedmalloc`, `dwarf5`, heap-base randomization. The opt-outs and
opt-ins that are plausible for this workload:

| Experiment | What it changes | Why try |
|---|---|---|
| `GOEXPERIMENT=runtimefreegc` | runtime returns/reuses memory more eagerly with compiler help | the 512 MiB standalone target; watch RSS vs CPU |
| `GOEXPERIMENT=mapsplitgroup` | map group layout KKKKVVVV | ingest maps (series, label sets) |
| `GOEXPERIMENT=newinliner` | new inliner | query/ingest hot paths, measure code size too |
| `GOEXPERIMENT=nojsonv2` | old `encoding/json` | response encoding A/B (golang/go#81315 is still open) |
| `GOEXPERIMENT=nosizespecializedmalloc` | disables the 1.27 allocator change | regression check only; removed in 1.28 |
| `GOEXPERIMENT=nogreenteagc` | old GC | p99 latency check; expected to lose on CPU |
| `GOEXPERIMENT=simd` | experimental `simd`/`archsimd` | not until the API is stable |

`exectracer2` is no longer an experiment (the redesigned tracer is the default
in 1.27). Run experiments through `bench-ab --new-env` and the e2e harness;
never ship a flag that only wins in a microbenchmark.

## cgo and DuckDB

The module pins `github.com/duckdb/duckdb-go/v2 v2.20001.0`, which bundles
**DuckDB v2.0.1** (`duckdb-go` encodes the engine version in the second semver
component since DuckDB 1.5). A driver bump also needs the `pinned` version in
`internal/query/duckstream` checked and moved, or streaming scans fall back to
the slower path.

cgo itself is cheap per call (~43–135 ns for an empty call on this host,
measured with Go 1.27.4). The ~6 µs per log row is DuckDB C++ work attributed
to `runtime.cgocall`, not trampoline overhead, which is why the levers are
rows and columns, not fewer Go wrappers. Go 1.26 is the only 1.25–1.27 release
with an official cgo-call improvement (~30%).

One custom-wrapper detail worth knowing: every Go pointer passed to C forces
its referent to the heap unless the C declaration carries **both**
`#cgo noescape` and `#cgo nocallback`; `noescape` alone still allocates because
a callback could grow the stack. Never add these speculatively.

**What Go profiles show:** cgo time is attributed to the Go call site
(`Appender.AppendRow` → `runtime.cgocall`), not inside DuckDB. Go's pprof does
not symbolize C/C++ frames. To see inside DuckDB:

- Build a symbol-full binary: `task dev:image-debug` (or `task build` on the host;
  the default image is stripped with `-s -w`). Without `.symtab`/DWARF, C++
  frames have no names.
- System profiler: `perf record -g -p <pid> -- sleep 30` then `perf report`;
  FlameGraph's `stackcollapse-go.pl` keeps Go frames readable. eBPF profilers
  (Parca Agent: 19 samples/s per logical CPU via eBPF, native unwinding) give
  continuous mixed Go+C flame graphs but need frame pointers/`.eh_frame` and
  symbols; verify against the debug image on the target kernel.
- DuckDB's own profiling, through SQL on the same connection:

```sql
SET enable_profiling = 'query_tree';     -- or 'json', 'query_tree_optimizer', 'no_output'
SET profiling_output = '/tmp/duck.prof'; -- overwritten by every query
SET profiling_coverage = 'ALL';          -- default SELECT
SELECT * FROM duckdb_settings() WHERE name LIKE '%memory%';
SELECT * FROM duckdb_memory();           -- DuckDB 2.0 tags; some allocator memory stays untagged
SELECT * FROM duckdb_temporary_files();
```

DuckDB 2.0 deprecated `profiling_mode` (detailed metrics are always collected)
and replaced `custom_profiling_settings` with `tracked_metrics`
(`CALL enable_profiling(format := 'json', save_location := '...', metrics :=
[...])`). `EXPLAIN ANALYZE <query>` returns the plan and per-operator timings
as a result set, which is the easiest form from Go. Logging has its own
settings (`enable_logging`, `logging_storage`, `logging_level`; query
`duckdb_logs`).

**Memory:** `GOMEMLIMIT` bounds only the Go heap; DuckDB's C memory
(~200 MiB of the standalone peak) is outside it. `duckdb_memory()` covers the
**buffer pool only**: on Linux the bundled allocator is jemalloc
(`duckdb_je_*`) with profiling compiled out, and large buffers come from
`BlockAllocator` mmap, which is why much of the RSS is untagged. Use
`duckdb_memory()`, cgroup `memory.stat`, `/proc/<pid>/smaps` and
`test/perf/memprobe.py`; allocator-level profiling would need a custom DuckDB
build, not a runtime flag.

## LSP, editor, static analysis

`gopls` should be configured for the `duckdb_arrow` build tag:

- `buildFlags: ["-tags=duckdb_arrow"]` plus `env: {"CGO_ENABLED": "1"}`;
  without them the tagged files (`grouped_rate.go`, `remotehot.go`, tests) are
  invisible to references/rename and the editor analyzes the `!duckdb_arrow`
  stubs instead (gopls can fail references with "no package metadata").
- `gofumpt: true`, `directoryFilters` for `bench/`, `data/`, `bin/`.
- `codelenses.test: true` enables **run test / run benchmark** lenses above
  `Test`/`Benchmark` functions.
- Compiler optimization details: gopls can annotate bounds/escape/inline/nil
  (`gopls.gc_details`); the CLI fallback is `task perf:gc-details --
  ./internal/query/promql` (`go build -gcflags='-m=1'`).
- Debugging: pass `-tags duckdb_arrow` to `dlv test` or attach to `bin/obsd`.
  Delve cannot step into C (DuckDB) frames; use the debug image for
  native profiling.

Static analysis for performance:

```bash
task lint          # both modules; non-zero on findings (part of task check)
task vet           # vets the tagged build, both modules, every analyzer on
task vuln          # govulncheck -tags duckdb_arrow ./...
```

For in-editor lint, the `golangci-lint` Zed extension can run the same
config (candidate; not installed).

`.golangci.yml` is narrow by design: the `gocritic` performance tag,
`perfsprint`, `prealloc`, `wastedassign`, `unconvert`, `makezero`,
`fatcontext`. The default linter set reports 61 pre-existing findings (mostly
`errcheck` on deferred `Close`), so it is not a useful first gate.

The baseline is clean since 2026-11-28: the 14 pre-existing findings
(span copies in result loops, `fmt.Sprint` on config values, slice
pre-sizing, two dead assignments, one `makezero` false positive marked
with `//nolint`) were fixed in one cleanup commit. They are off the ingest
path, so the commit was checked with the correctness suites rather than an
A/B. `task lint` now fails on any finding and runs in `task check` and the
pre-commit hook.

## PGO

PGO needs no code change: `go build` uses `default.pgo` from the main package
directory by default (`-pgo=auto`), applying it to the package's transitive
dependencies.

```bash
task perf:pgo-collect   # profile-up (standalone + pprof), replay mix, 60 s CPU profile
                        # -> bench/pgo/<name>/cpu.pprof, merged into cmd/obsd/default.pgo
task perf:pgo-merge -- bench/pgo/a/cpu.pprof bench/pgo/b/cpu.pprof   # manual merge
task perf:pgo-ab        # builds obsd:pgo-off (--build-arg PGO=off) and obsd:pgo-on,
                        # then runs the rotating end-to-end A/B
```

Collect under the workload you care about (mixed ingest + dashboard queries),
refresh after hot-path changes and on every Go minor, and keep the file only if
it clears its kill criterion (the plan says "≥3% lower CPU at the same
throughput", reject below 2%). `-pgo=off` exists precisely for the A/B; the
Dockerfile exposes it as a build arg.

## Go version watch

Go 1.27.4 is the current stable (2026-11-10). Go 1.28's freeze is expected
around 2026-11-24, RC about mid-December, GA about February 2027. The changes
that matter here are the proposed Go+assembly rewrite of `runtime/cgo`
(golang/go#81450, landing on tip but **not confirmed** for 1.28) and the
`net/http` transport pool. Test an RC with:

```bash
GOTOOLCHAIN=go1.28rc1 go test -tags duckdb_arrow ./...
GOTOOLCHAIN=go1.28rc1 task perf:micro-ab BASE=HEAD -- --count 10
```

Adopt only if no scoreboard metric regresses by more than 3%.

## Cheat sheet

```bash
task tools                                        # install pinned tools
task perf:micro -- -bench . -count 10             # microbenchmarks
task perf:micro-ab BASE=origin/main               # interleaved + benchstat
task perf:gc-details -- ./internal/query/promql   # escape/inlining diagnostics
task perf:profile -- --name mixed --seconds 60    # pprof + trace bundle
task perf:profile-up / task perf:profile-down     # standalone with pprof :6060
task perf:pgo-collect / task perf:pgo-ab          # PGO pipeline
task perf:ab BASE=img NEW=img                     # end-to-end image A/B
task perf:paired -- OUT base=img new=img          # rotating large-corpus CPU trial
task perf:steady -- OUT base=img new=img          # fixed ingest rate: query latency and CPU used
task perf:steady -- OUT base=img new=img --factor 4   # the same with both CPUs full; both wait for a quiet machine and repeat disturbed trials
task perf:sysprofile -- bench/sys/1               # whole process with DuckDB frames, disk, memory; HTML flame graphs
task lint / task vuln
task vps:sync / task vps:run -- test:l5
```

## Attribution switches (round 4)

Both are off by default and do not change any timing:

- `OBS_MODES_FULL_LOGS=1`: `modes.py` saves the full, timestamped logs of
  every service for each pass to `services.log`, before tearing the stack
  down.
- `OBS_REPLAY_ACK_LOG=1`: the replay prints one
  `ACKLOG<TAB>signal<TAB>writer<TAB>start_unix<TAB>latency_ms<TAB>job` line
  per request of the small (200-series) job; `OBS_REPLAY_ACK_LOG=all` does
  it for every job, including 2000. The 200-batch span phase is only
  10,000 spans, about 100 ms on a VPS. One stall there reads as a large
  throughput drop, so check these lines before calling a regression.
