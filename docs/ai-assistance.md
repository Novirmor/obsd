# AI assistance in obsd's development

We built obsd with substantial help from generative AI. This page says
how, and what that means for the code you are reading.

## How the work was divided

- **A human maintainer directed each step.** The maintainer set the
  scope and priorities, accepted each round, ran the benchmark sessions
  and made the release decision. Nothing shipped without their explicit
  OK. The [roadmap](roadmap.md) records those decisions as they happened.
- **AI coding agents did the typing.** Coding agents wrote the code,
  tests, documentation and benchmark tooling from structured briefs, and
  ran the analysis. The agents also proposed experiments; the maintainer
  picked which to run, and the measurements settled the outcome.
- **The numbers come from measurements.** Each performance claim in this
  repository comes from the repository's own harnesses (`task`,
  `test/perf/modes.py`, the VPS session runners), run on real hardware.
  Agents wrote the harnesses and read the results; the hardware produced
  them. We recorded negative results too, such as the rejected
  `OBSD_APPEND_FLUSH_ROWS` arm and PGO, which we measured and dropped.

## What an AI-assisted change had to survive

The git hooks and CI run the same levels
([testing](testing.md#the-local-gate)):

- `task check` (L1 + L2) on each push, and again in CI: `gofumpt`, `vet`,
  `lint` (including `gocyclo`/`gocognit <= 30`), `ruff`/`ty`, `tidy`, link
  and docs checks, unit/integration/Python tests, `deadcode`, and
  `security`.
- `task ci` before a merge: the e2e suites, the PromQL differential
  (661/661 against a real Prometheus 3.7), the upstream fixture suite
  (80/80), native-histogram compliance.
- A performance claim needs the harness: a balanced A/B for a change
  between builds, the L5 scoreboard for obsd against the native stack
  ([AGENTS.md](../AGENTS.md#performance-and-vps) has the rules). We treat a
  number without a method as a hypothesis.
- Tests pin the key contracts (the lake schema, the WAL format,
  byte-compatible API responses) against the real upstream binaries.
  They include crash tests for the durability guarantee
  (SIGKILL-after-acknowledgement: 0 lost, 0 duplicated).

## About the git history in this repository

The public repository starts with a clean `v0.1.0` initial commit. We
kept the development history private: the dated benchmark sessions,
results and research notes. The [roadmap](roadmap.md) and the README
summarize its outcome.

## Licensing

AI-assisted code gets the same license as the rest: everything in this
repository is Apache-2.0 under "the obsd authors" (see the
[LICENSE](../LICENSE)), and
[THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md) lists the embedded
third-party modules.
