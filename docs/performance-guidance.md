# Performance guidance

Go-runtime performance goals and practices for `obsd`. The baseline toolchain
is **Go 1.27.4**, and the facts below are as of 2026-11-21. For the Go version
research behind this document, see
`docs/research/reports/Go version upgrade outlook.md`.

> These are hypotheses ranked by expected payoff. Validate each one against the
> existing benchmarks (`docs/benchmarks.md`, `test/perf/`) before and after you
> change anything.

---

## 0. Ground rules

- **Measure first.** Change nothing without a before/after number from the same
  machine, image and dataset.
- **Track one metric per goal.** Every goal below has a metric and a target.
- **Watch tail latency as well as the mean.** Report p50, p99 and max for queries.
- **Run the build you ship.** Benchmark with `CGO_ENABLED=1 -tags duckdb_arrow`
  inside the same builder and runtime images used in production.
- **Re-baseline on every Go bump.** Patch releases ship roughly monthly, and
  regressions do land in them.

---

## 1. Baseline (do this first)

| Metric | Source |
|---|---|
| Ingest throughput (samples/s, log lines/s) | `test/perf/` load runs |
| Query latency p50/p99 (PromQL, LogQL) | `test/perf/` query runs |
| GC CPU share | `runtime/metrics`: `/cpu/classes/gc/total:cpu-seconds` ÷ `/cpu/classes/total:cpu-seconds` |
| Heap and RSS | `/memory/classes/heap/objects:bytes`, container RSS |
| Allocations per op | `go test -bench . -benchmem` |
| cgo calls | `/runtime/cgo/calls` counter, or `runtime.NumCgoCall()` |

Capture CPU, heap, allocs and mutex/block profiles (`net/http/pprof`) under a
realistic **mixed** load of ingest and queries running at the same time.

**Target:** one command that produces a comparable report, so every later
change is a diff against it.

---

## 2. JSON encoding of query responses

**Why:** since Go 1.27, `encoding/json` is built on json/v2. Decoding got
faster, but encoding **slices of structs is 1.5–2x slower** (golang/go#81315,
still open). Prometheus/Loki matrix and stream responses have exactly this
shape.

**Steps**
1. Benchmark encoding of large matrix, vector and streams responses.
2. Compare a normal build with one built using `GOEXPERIMENT=nojsonv2`, which
   uses the old encoder.
3. If response encoding is a significant share of query CPU, write a
   hand-rolled streaming encoder for the hot response types. Use
   `encoding/json/jsontext`, or append bytes with `strconv.AppendFloat` /
   `AppendInt` straight into a pooled buffer. Avoid reflection on the hot path.
4. Stream to the `http.ResponseWriter`. Don't build the whole response in
   memory first.

**Targets**
- Encoding is no slower than it was on Go 1.26.
- Encoding is under 10% of CPU for a large range query.

---

## 3. Profile-guided optimization (PGO)

**Why:** PGO typically gives a **2–14%** CPU reduction with no code changes.
It has been stable since Go 1.21, and the toolchain picks up `default.pgo`
automatically.

**Steps**
1. Collect several 30–60 s CPU profiles under the mixed load from section 1.
2. Merge them with `go tool pprof -proto a.pprof b.pprof > cmd/obsd/default.pgo`.
3. Commit the file. `go build` uses it automatically for the `main` package in
   that directory.
4. Refresh it whenever the hot paths change significantly, and at least once
   per Go minor release.

**Target:** at least 3% lower CPU at the same throughput. Watch build time and
binary size as well.

---

## 4. cgo crossings into DuckDB

**Why:** Go 1.26 cut the cost of each cgo call by about 30%. Even so, how
**many** calls you make dominates how expensive each one is. Calls that go
per row, per value or per series grow with the size of the data.

**Practices**
- Move data in bulk. Use Arrow record batches (`duckdb_arrow`) and the
  appender, not per-row `Exec` or `Scan`.
- Reuse prepared statements and connections. Don't prepare the same statement
  on every request.
- Do filtering and aggregation in SQL. Return reduced results, not raw rows to
  post-process in Go.
- Don't pass Go pointers into C in loops. Batch, and pin only when you must.
- Release Arrow records and DuckDB results promptly with `Release()` and
  `Close()`, because they hold C memory that the Go GC can't see.

**Targets**
- cgo calls per ingest batch and per query are **O(1) in the row count**.
  Verify this with the `/runtime/cgo/calls` delta per operation.
- No hot loop crosses into C once per element.

---

## 5. Memory and garbage collection

**Why:** Green Tea GC has been the default since Go 1.26. It cuts GC CPU by
10–40%, which is roughly 1–4% of total CPU. Large Arrow and DuckDB buffers held
on the Go heap still inflate heap size and GC work.

**Practices**
- Set `GOMEMLIMIT` to about **80–90% of the container memory limit** so the GC
  tightens up before an OOM. When `GOMEMLIMIT` is set and `GOGC` is not, obsd
  raises `GOGC` to 400 itself: the Go heap is small but churns hard during
  ingest, and at 100 it cost ~11% CPU (measured: +32% samples/s, −18% mix p95,
  same peak RSS).
- Keep bulk data **off the Go heap** where possible: DuckDB-owned memory, or an
  Arrow allocator that is released explicitly.
- Account for DuckDB's own memory (`memory_limit` setting) separately from
  `GOMEMLIMIT`. Together they must fit within the container limit.
- Check tail latency once against `GOEXPERIMENT=nogreenteagc`. Keep the default
  unless p99 is clearly worse.

**Targets**
- GC CPU stays **under 5%** at steady state.
- No GC-correlated p99 spikes.
- No OOM kills at the configured limits.

---

## 6. Allocations in the ingest hot path

**Why:** ingest allocates for every sample and every label. Go 1.27's faster
small allocations (up to 30% for objects under 80 bytes) help, but avoiding the
allocation helps more.

**Practices**
- Reuse decode buffers for remote-write, OTLP and Loki push. Use `sync.Pool`
  for per-request scratch structs and byte slices.
- Intern label names and common values. Hash with `xxhash` over the raw bytes
  without building intermediate strings.
- Pre-size slices and maps with `make(..., 0, n)`.
- Avoid `fmt` and `strings.Builder` on hot paths. Use the `strconv.Append*`
  functions instead.
- Use `-gcflags=-m` to find accidental heap escapes in hot functions.

**Targets**
- Allocations per ingested sample trend toward **zero** at steady state,
  checked with `-benchmem` on ingest microbenchmarks.
- Allocations stay off the top of the alloc profile under load.

---

## 7. GOMAXPROCS and container sizing

**Why:** since Go 1.25 the runtime sets GOMAXPROCS from the cgroup CPU limit
(rounded up) and updates it periodically. CPU *requests* are ignored. Calling
`runtime.GOMAXPROCS` yourself (for example through `automaxprocs`), or setting
the `GOMAXPROCS` environment variable, turns this off.

**Practices**
- Don't add `automaxprocs`, because it is redundant now.
- Set a CPU **limit** in compose/Kubernetes if you want GOMAXPROCS bounded.
  Otherwise it equals the node's core count.
- Size DuckDB `threads` to match, so DuckDB's thread pool and the Go scheduler
  don't oversubscribe the CPU together.

**Target:** GOMAXPROCS (log it at startup) matches the CPU limit in every
deployment mode, and CFS throttling stays near zero.

---

## 8. Go-version regression guard

**Why:** Go 1.28 (expected around February 2027) changes things that touch this
workload. The development branch builds `runtime/cgo` in pure Go by default,
rewrites the `net/http` Transport connection pool, and makes TLS clients check
certificate revocation by default.

**Practices**
- When an RC is out, run the section 1 benchmark with
  `GOTOOLCHAIN=go1.28rcN`, with the focus on cgo-heavy query paths.
- Known open issues to watch on 1.27.x:
  - golang/go#81315 (JSON marshal of struct slices).
  - golang/go#81759 (stop-the-world stalls while goroutines are blocked in pipe
    reads).

**Target:** adopt a new minor version only if no key metric regresses by more
than 3%.

---

## Not worth it yet

- The experimental `simd` / `simd/archsimd` packages: the API is still
  unstable.
- Micro-tuning map internals or setting experimental runtime flags in
  production.

---

## Checklist for a performance change

- [ ] Baseline captured (section 1) on the same image and dataset
- [ ] One goal and metric named in the PR description
- [ ] Before/after numbers included (mean, p99, allocs/op, GC CPU share)
- [ ] Built with `CGO_ENABLED=1 -tags duckdb_arrow`
- [ ] `default.pgo` refreshed if hot paths moved
- [ ] e2e suite still passes
