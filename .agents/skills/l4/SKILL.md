---
name: l4
description: Runs the Docker test level (L4) of obsd and reads its results. Use when a change needs the e2e, split, Redis or conformance suites, or before a merge into main.
---

L4 runs in Docker on this machine: the black-box e2e suites, the upstream
fixtures with the full PromQL compliance suite against a real Prometheus,
and the hot-path microbenchmarks. It writes `bench/l4/<name>/results.tsv`
and a short Markdown/PDF report.

## Steps

1. **Check the host.** `docker info` answers. Run `task test:e2e-down` to
   remove stacks a previous run left behind. Done when `docker ps` shows no
   `obs-e2e` containers.
2. **Run** `task test:l4 NAME=<round>`, or only the suites
   [`verify`](../verify/SKILL.md) named (`task test:e2e`,
   `task test:e2e-split`, `task test:e2e-redis`, `task test:e2e-ha`, `task test:e2e-disk`, `task test:helm`, `task test:correctness`).
   It fetches `bin/prometheus` when it is missing. Done when the task has
   exited.
3. **Read** `bench/l4/<round>/results.tsv`. For each `FAIL` row, rerun that
   suite alone and read its first failing case. The suites are
   deterministic: a failure that moves between cases across reruns is a
   concurrency bug in obsd (the last one was shared memory between
   queries in the Prometheus engine adapter,
   [lessons learned](../../../docs/lessons-learned.md) item 31). After a
   fix, rerun the suite 10-15 times before calling it stable. Done when
   every row is `PASS` or each failure has a named cause.
4. **Clean up** with `task test:e2e-down`, also after a failure. Done when
   `docker ps` shows no `obs-e2e` containers.
5. **Keep fuzz findings.** A `test:fuzz` failure writes the input to
   `<package>/testdata/fuzz/<Target>/`. Commit that file with the fix: it
   then runs as a plain test in L2 on every push.
6. **Report** the results table and the report path. The microbenchmarks
   run 100 iterations to prove they still build and run; quote their
   numbers as a smoke check only. A performance claim needs
   [`perf-ab`](../perf-ab/SKILL.md).
