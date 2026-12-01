# Lessons learned: optimizing obsd (Go), November 2026

What three days of measured, step-by-step optimization taught us: ingest
and durability first, then freshness and dashboards during ingest, split
mode, and memory. Each item names what happened and what we would do
the same way, or differently, next time. The numbers come from rotated
A/Bs through the repository's own harness; the raw session record lives
in the development history. Every environment knob is listed in
[environment.md](environment.md).

## Measuring

1. **Only same-run comparisons count.** On this host, run-to-run variance is
   about ±30%. The unchanged reference Loki moved 488k → 331k lines/s
   between sessions. Every decision came from a rotated A/B: each image runs
   in both orders in the same session, and we compare medians. We never
   compared a new number against an old scoreboard.

2. **Microbenchmarks find levers; end-to-end runs decide.** The appender
   microbench said that dropping list columns saves 60% of a span row.
   End to end, spans gained 11–13%, because decode and JSON still dominated.
   The reverse also happened: the deferred flush gained 2–4× in micro and
   1.6–4× end to end. Run both, and keep only what survives the end-to-end
   run.

3. **Profile before you explain.** At least four times, the obvious story
   was wrong:
   - The mix tail was not the global lock: removing it moved p95 only −7%.
     It was CPU contention on 2 cores.
   - A grouped-rate regression of 127 → 396 ms was not the query. It was the
     GC, which spent more than half the CPU scanning request batches that a
     truncated slice kept alive (see 9).
   - Cross-signal interference of −24…−36% was not CPU, because the process
     used 1.5 of 16 cores. It was not a per-database lock either: a separate
     `ATTACH ':memory:'` per signal changed nothing. It was fixed cost inside
     DuckDB's appender flush and commit.
   - The slow dashboard during ingest was not CPU contention, which is what we
     first concluded and wrote down. With equal, paced load the grouped-rate
     panel stayed at ~200 ms with 6 CPUs and in the isolated split querier.
     An isolated probe showed the real cause: the lake scan reads every
     series in the time window, so foreign series written into the same
     range cost 18 → 161 ms. Equal-load and equal-CPU variants
     (`OBSD_CPUS`) are what exposed it.
   - The "explicit flush" row going 16 → 95 ms was an artifact of the
     benchmark's shape, not a slower flush.

4. **A benchmark encodes assumptions; know which ones.**
   - The clients in the replay are closed-loop: each writer waits for its
     ACK. So a write linger (wait 1 ms for more requests) cut small-job
     ingest by 35–55%, because a group of four never filled.
   - The mixed workload is not paced per unit of ingest: a faster ingest
     build makes the mixed queries look slower.
   - The per-tenant rate limit (5 MB/s in `small`) silently capped the
     replay until a fast build hit it with a 429. The bench now raises only
     that limit (`test/perf/*-bench.yaml`).

5. **Cgroup CPU per item is the honest throughput metric.** Items per second
   moves with host noise. CPU microseconds per item from the container's
   cgroup (`paired.py`) do not. They also caught the GC regression, which
   wall time alone blamed on the query.

## Engineering

6. **Fixed costs per call dominate, not per-row costs.** In order of payoff:
   - An appender flush costs ~0.5 ms on the span table (~25 µs per column),
     whatever the row count.
   - A `BEGIN`/`COMMIT` pair costs ~0.25 ms.
   - `lake.snapshots()` costs 15 ms at 3,000 snapshots, against 0.36 ms when
     reading the metadata table directly.
   - duckdb-go materializes the whole result before Go sees the first row.

   Each fix amortized or removed a fixed cost; none made the per-row work
   faster.

7. **Decouple ACK from visibility, then make durability explicit.** ACK after
   the append and flush the appenders lazily: on read (`Acquire`), on a
   50 ms timer, past 64k rows, or at rotation. That gave 1.6–4× ingest.
   Doing it without a WAL would have kept the existing gap: ACKed hot data
   lost on a crash. The WAL closes that gap. It is cheap only with group
   commit and `batch` sync: fsync takes 0.7–0.9 ms on this SSD, and each
   closed-loop client pays it in full.

8. **Exactly-once is a catalog property.** The lake commit names the WAL
   segments it contains (`commit_extra_info`), so replay skips them even
   when their files survived a crash between commit and delete. A
   post-commit "delete the file" step would have duplicated data on exactly
   that crash.

9. **`s = s[:0]` is not "free the memory".** The backing array keeps every
   element alive. Under `GOMEMLIMIT` that turned into GC thrash costing 3×
   query time. Use `clear(s)` before truncating any slice of pointers that
   outlives a cycle.

10. **Superset invariants make caches safe.** The in-memory series index may
    hold series without samples in a snapshot, but it may never miss one.
    Every update path was written to err toward a superset: add before the
    rows are visible, keep rows from failed requests. That made the index
    safe under concurrent flushes, foreign writers and failed groups without
    locking readers out.

11. **Tag your own commits.** Reading `current_snapshot()` after a commit
    returns a later id when another process commits in between, and that
    double-counts for readers pinned in the gap. Tagging the commit
    (`set_commit_message`) and looking it up exactly fixed it.
    `TestFlushRecordsItsOwnSnapshot` injects the foreign commit and fails
    on the old code.

12. **Defaults uncover bugs that opt-in features hide.** Turning the WAL on
    by default in every test exposed a crash on a request that failed to
    encode, after all WAL-specific tests had passed. The default WAL
    directory also collided with DuckDB's own `<catalog>.wal`.

13. **Reach into a dependency only behind a version pin.** The streaming scan
    reads duckdb-go's hidden C connection, the first field of `duckdb.Conn`.
    It is active only for the pinned driver version, `TestPinnedDriverLinked`
    fails after a bump, and `OBSD_DUCKSTREAM=off` falls back to Arrow. That
    made a 22% grouped-rate gain acceptable.

## Process

14. **Kill criteria before code.** Every plan item stated what result would
    reject it. Rejected and documented, with numbers:
    - write linger;
    - 24 MB hot buffer;
    - integer trace ids;
    - ACK-before-flush without a WAL.

    Rejections are results too.

15. **One step, one A/B, one commit.** Small commits with their A/B in the
    message made it easy to tell which change moved which number, and to
    revert one without the others.

16. **Keep scope tight.** Storage-format experiments were off limits
    during this work. Changes kept the lake contract and the
    `-print-config` output identical.
    New knobs went into the environment (`OBSD_WAL_*`, `OBSD_APPEND_LAG`,
    `OBSD_PPROF_ADDR`, `OBSD_DUCKSTREAM`) instead of config fields.

17. **Watch out for your own tooling.** `pkill -f name` killed the shell whose
    command line contained the name, and once it missed processes started
    with a relative path. That led to deleting the data of a still-running
    process. Use `pkill -x` and check with `pgrep -a` first.

## Freshness, caching and split mode

18. **Measure the user-visible thing under the load that hurts it.** The
    first harness measured dashboards on a quiet store. Step 0 added a
    paced open-loop phase (metrics 100k/s, logs 5k/s) and equal-CPU
    variants. Only then did the real problems show: split freshness of
    ~1.9 s (the flush interval) and a grouped-rate panel at ~200 ms during
    ingest.

19. **Selectivity beats raw speed.** The panel scanned every series in the
    time window. A semi-join on the selected series ids, used only when the
    selection is under 80% of the metric's series, took it from ~200 to
    17–23 ms under ingest. The same fix in a faster engine would still have
    read 10× too much.

20. **Use metadata you already have, but only when it is exact.** Hot-only
    reads skip the lake when DuckLake's column stats prove the lake holds
    nothing newer than the range start. The stats are used only when they
    were read at exactly the pinned snapshot version; anything else falls
    back to the full read.

21. **A cache is a correctness feature first.** The results cache reuses
    step-aligned points older than `now − 5m`. Late writes are the hard
    part: each batch with samples older than the bound stamps its series
    with a sequence, and a cached result is stale if one of its series has
    a newer mark. The ordering (mark before append, make visible before
    read) is what makes it safe, and the tests inject the late write
    between the two.

22. **Never put a network round trip on the write path.** Synchronous Redis
    marks cut split ingest to 215k/s. Deferring them, collected per write
    and published before the rows can reach any reader (ServeHot, flush
    commit, Acquire), restored it. Repeated late writes to the same series
    then cost one mark.

23. **Design for the shared service restarting.** A restarted Redis reset
    the mark sequence, so old cache entries looked newer than fresh marks.
    A missing counter now starts at the current time in microseconds, which
    is above any sequence handed out before.

24. **Send intent, not SQL, between processes.** The querier asks ingesters
    for hot rows with a structured filter (`RemoteFilter`: tenant, metric,
    series ids, label matchers) that the ingester turns into SQL itself.
    That kept the internal endpoint safe, and it let the ingester pick a
    cheaper plan the querier could not know about:
    - raw sample rows without the `metric_name` join (12 ms → under 1 ms);
    - log label matching on the dictionary, where each label set appears
      once, instead of decoding the map of every row;
    - an `X-Obsd-Rows: 0` header so the querier skips empty answers.

25. **Grace periods need an explicit failure.** An ingester keeps flushed
    generations for `OBSD_HOT_GRACE` (5 s). A querier pinned to an older
    lake version gets a 409 (`ErrHotGone`) and retries on a newer snapshot,
    instead of silently missing rows.

## Memory

26. **Know which allocator owns the bytes.** `GOMEMLIMIT` bounds the Go
    heap only. DuckDB's C memory, ~200 MiB of the standalone peak, is
    neither seen nor bounded by it, and most of it is untagged in
    `duckdb_memory()` and outside `memory_limit`. Reading `smaps` by
    mapping, together with `obsd_go_memory_mapped_bytes` and
    `obsd_duckdb_memory_bytes{tag}` (`test/perf/memprobe.py`), split the
    working set into Go heap, jemalloc extents and the buffer pool.

27. **Retention for a rare failure is a permanent cost.** Buffered requests
    were kept so that a failed append could be replayed. That cost 30 MiB
    of Go heap at all times. Validating each request against the table
    schema before appending made the failure path unnecessary.

28. **Representation is the memory lever.** Grouped-rate points as
    `[]struct` with pointers, against fixed 12-byte blocks (uint32 offset +
    float64): 265 → 58 MB allocated per large query, and the query got
    faster.

29. **Most knobs do nothing, and that is worth writing down.** Allocator
    flush threshold, background threads, a lower `memory_limit`,
    `GOGC=100`, `MALLOC_ARENA_MAX=2` and a smaller appender-flush bound
    either stayed inside the ±40 MiB noise or cost ingest. Each was tried
    behind an environment knob (`OBSD_DUCKDB_SETTINGS`,
    `OBSD_APPEND_FLUSH_ROWS`) so trying it needed no rebuild.

30. **Write down wrong conclusions as corrections.** We first explained the
    slow dashboard as CPU contention and wrote it into the docs, and we
    once proposed sorting the lake by metric when it already was. Both
    were corrected in place, with the evidence, rather than left to
    mislead the next reader.

31. **Know who owns a pointer you hand to someone else's engine.** The
    native-histogram path reads through Prometheus' engine. We converted
    its result after `qry.Close()`, which returns the result's points and
    histograms to the engine's pools, and our iterator returned the stored
    `FloatHistogram` while the engine copies other samples into what
    iterators return. Concurrent queries overwrote each other's histograms.
    It was written off as a harness flake: one different case failed
    in about half of the runs, and the inputs were always right. Read the
    interface contract (`chunkenc.Iterator.AtFloatHistogram` takes a buffer
    for a reason), and use a result only before releasing it.

## Still open

- **Split ingester memory:** 451 MiB at peak, more than all of standalone.
  Candidates are the 5 s hot grace and buffered ServeHot answers
  (streaming instead).
- **DuckDB C memory:** ~200 MiB of the standalone peak, untagged; needs
  allocator profiling inside DuckDB.
- **Grouped-rate point buffer:** 38 MiB of Go heap on the large query;
  value compression could save 20–30 MiB.
- **Watch items:** split log ingest (needs a split-only A/B mode in the
  harness), log panels in split under paced ingest (~65 ms), span ingest
  still 0.3–0.4× native.
- **Not started:** PGO (plan 2.6).
- **PGO:** measured in a balanced A/B and not kept; the profile is
  absent from the tree and the tasks remain for a future attempt.
