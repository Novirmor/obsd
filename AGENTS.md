# AGENTS.md

obsd is one Go service that stores metrics, logs and traces in DuckLake
(Parquet, local or S3) and serves them through the Prometheus, Loki and
Jaeger HTTP APIs. Ingest goes to a WAL and an in-memory DuckDB hot buffer
that is flushed to the lake; a query reads one pinned lake snapshot plus
the hot generations that snapshot does not contain. PromQL and LogQL
compile to DuckDB SQL; native-histogram queries run on the embedded
Prometheus engine. Keep the storage and query contract in Go, in one
implementation. Data flow and modes: [docs/architecture.md](docs/architecture.md).

## Building and testing

- Run everything through `task` (`task --list`). Packages under
  `internal/store`, `internal/server` and `test/compliance` need cgo and the
  `duckdb_arrow` tag; for a plain `go` command add `-tags duckdb_arrow`.
- `test/compliance` is a second Go module. After adding a direct import,
  run `go mod tidy` in the root **and** in `test/compliance`; the
  `tidy-check` hook checks both.
- Commit and push through the hooks (`task hooks` once per clone): the
  pre-commit hook runs L1, the pre-push hook L1 + L2 (`task check`), and CI
  runs L1, L2 and L3 as separate jobs. A merge into `main` needs a green
  `task ci` (adds L3 and the Docker L4); say so in the merge commit. Each
  suite belongs to one level: put a new suite in the level that matches
  what it needs ([docs/testing.md](docs/testing.md)).
- L1 includes `tools/checkdocs.py`: a new `OBSD_*` variable, `obsd_*`
  metric or `task` name must appear in its doc
  ([environment](docs/environment.md), [metrics](docs/configuration.md#self-metrics))
  in the same commit.
- Keep each non-test Go file at 600 lines or fewer, one responsibility per
  file; the L1 check `tools/checkgodfiles.py` enforces the limit. Split a
  growing file by what its parts do, as `internal/store` and
  `internal/query/*` are split.
- Exactly-once checks over logs must page: Loki `query_range` returns at
  most 5000 lines.

## Contracts

Change these only additively, keep existing data working, and cover the
old form with a test.

- **Lake schema** (`internal/store/schema.go`): tables, columns, types,
  partitioning, sort order.
- **Series identity:** the series id is the xxhash64 of the sorted label
  set, `__name__` included (`internal/model`).
- **WAL format** (`internal/store/wal_codec.go`): a new layout bumps
  `walVersion`, and older segments still replay.
- **API responses** match Prometheus, Loki and Jaeger byte for byte where
  `test/upstream/testdata` checks them. Record new fixtures from the real
  upstream binary and note the source in its `SOURCES.md`.
- **Configuration:** the YAML keys and `-print-config` output are public;
  `-print-config` redacts secrets (`config.Redacted`, `config.RedactDSN`).
  A new runtime knob is an `OBSD_*` environment variable, documented in
  [docs/environment.md](docs/environment.md), not a config field.
- **Generated SQL:** build it with `internal/sqlb`, never with `fmt` or
  `+`; request values enter only through `sqlb.Str`. `TestFormatsAreLiterals`
  enforces this. `test/sqlgolden` records every statement obsd sends: when a
  change is meant to alter SQL, rerun it with `-update` and review the diff
  in the same commit.
- **Internal hot reads** (`POST /internal/v1/hot`, Arrow IPC):
  [docs/split-redis-test.md](docs/split-redis-test.md).

## Skills

Workflows and subsystem rules live in `.agents/skills/<name>/SKILL.md`
(Claude Code finds them through `.claude/skills`). Read the skill when its
case applies:

| Skill | When |
|---|---|
| [`verify`](.agents/skills/verify/SKILL.md) | before committing a code change or calling it done: which suites and levels it needs |
| [`l4`](.agents/skills/l4/SKILL.md) | running the Docker level (e2e, split, Redis, conformance) |
| [`store`](.agents/skills/store/SKILL.md) | changing `internal/store` or `internal/ingest`: invariants and their tests |
| [`query`](.agents/skills/query/SKILL.md) | changing `internal/query`: the two PromQL engines, LogQL, traces |
| [`api-contract`](.agents/skills/api-contract/SKILL.md) | an API response or upstream fixture changes |
| [`perf-ab`](.agents/skills/perf-ab/SKILL.md) | a performance claim about a change |
| [`docs-sync`](.agents/skills/docs-sync/SKILL.md) | a variable, metric, endpoint, task or contract changes |
| [`l5`](.agents/skills/l5/SKILL.md) | started by the maintainer only: VPS scoreboard or VPS A/B |
| [`merge-round`](.agents/skills/merge-round/SKILL.md) | started by the maintainer only: gate, merge and clean up a round |

## Performance and VPS

- A performance claim names its method: a balanced A/B between two builds
  ([`perf-ab`](.agents/skills/perf-ab/SKILL.md)), or the L5 scoreboard for
  obsd against the native stack.
- Keep scratch output in `bench/` (gitignored) and Go files out of it:
  `go vet ./...` picks them up.
- A VPS session runs only with the maintainer's explicit OK for that
  session, and ends with the droplet, firewall, key and volumes destroyed,
  also on failure. `DIGITALOCEAN_TOKEN` comes from the environment; keep it
  out of output and commits.

## Documentation

- Code, comments, commits and docs are in English.
- New docs go in `docs/` and in the [index](docs/README.md); plans are
  `docs/*-plan.md` with a status line at the top.
- Dated reports keep the numbers they measured; add a status note instead
  of editing them.
- When moving a doc, update every relative link; the pre-commit hook
  (`tools/checklinks.py`) fails on a broken one.

## Git and the maintainer

- Commit style: `feat(scope): …`, `fix(scope): …`, `perf(scope): …`,
  `test: …`, `docs: …`, `refactor: …`; one logical change per commit.
- Larger rounds get their own worktree and branch (`feat/<topic>`). Remove
  the worktree when the round is merged; keep an unmerged experiment worth
  keeping as an `archive/<branch>` tag.
- Report results as measured, with failures and skipped steps.
- Ask before pushing, merging, deleting data or volumes, or creating cloud
  resources.
