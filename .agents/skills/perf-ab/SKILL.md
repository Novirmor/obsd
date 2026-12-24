---
name: perf-ab
description: Measures whether one obsd build is faster or slower than another with a balanced A/B. Use for a performance claim about a change, a suspected regression, or a perf optimization round.
---

A balanced A/B replays the same mixed workload against two standalone
images in rotated order. It answers "did this change move performance".
obsd against the native stack is a different question, answered by the L5
scoreboard ([`l5`](../l5/SKILL.md), run by a person).

## Steps

1. **Pick the venue.** This machine shows direction only: its run-to-run
   variance is about ±30%. A claim that goes into docs, a commit message or
   a release note needs the VPS venue, which costs money and needs the
   maintainer's OK: stop and ask them to run `/l5` with the A/B. Done when
   the venue is named in your notes.
2. **Build both images** from clean checkouts of the two commits, so
   uncommitted files cannot leak into either:
   `git worktree add <dir> <commit>`, then `docker build -t obsd:ab-<label>
   --build-arg VERSION=<commit> <dir>` for `base` and `new`. Labels are
   alphanumeric. Done when `docker image ls obsd` shows both tags.
3. **Run** `task perf:ab BASE=obsd:ab-base NEW=obsd:ab-new NAME=<round>`
   (6 passes, results cache off; `PASSES=N` for more). Done when
   `bench/ab/<round>/summary.tsv` exists.
   For a change to queries or to ingest CPU cost, also run `task perf:steady
   -- bench/steady/<round> base=obsd:ab-base new=obsd:ab-new`: a fixed
   ingest rate, about 450 queries per pass and the CPU used. Passes of one
   build differ by about 3% there (2026-12-23), so it shows changes the mix hides.
4. **Judge every pass**, then the medians. A change that wins on the
   median but loses in one or more passes is not a win yet: split-mode
   regressions in particular show up in single passes. Done when each
   metric you report has its per-pass values next to the median.
5. **Clean up** the worktrees (`git worktree remove`) and the two images.
6. **Report** the commits, venue, pass count, per-pass table and verdict.
   A difference inside the run-to-run spread is "no measurable change".

Profiling and tooling for finding the cause:
[docs/go-perf-tooling.md](../../../docs/go-perf-tooling.md),
[docs/performance-guidance.md](../../../docs/performance-guidance.md).
