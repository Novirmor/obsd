---
name: verify
description: Picks and runs the test suites that prove a change to obsd works. Use before committing a code change, before saying a change is done, or when deciding whether a change needs the Docker suites (L4).
---

The hooks run L1 on commit and L1 + L2 on push, so this skill covers what
they leave open: running the narrowest suite while you work, and deciding
whether the change also needs L3 or L4. Levels and suites:
[docs/testing.md](../../../docs/testing.md).

## Steps

1. **Map the change.** List the changed paths (`git diff --name-only main...`,
   plus uncommitted files) and look each one up in the table below. Done
   when every changed path has a row; a path with no row takes the row of
   its nearest parent directory.
2. **Run the narrow suites** for each row while you work: `go test -tags
   duckdb_arrow ./<package>/ -run <Test>` first, then the row's task. Done
   when each listed task has passed once on the final code.
3. **Run L4 when a row says so**, through the [`l4`](../l4/SKILL.md) skill.
   Done when every L4 suite the rows name has passed.
4. **Report** each suite you ran with its result, and each level you
   skipped with the reason. A failing conformance or e2e suite is read as
   step 3 of [`l4`](../l4/SKILL.md) describes.

## Change → suites

| Changed path | While working | Also needs |
|---|---|---|
| `internal/store/`, `internal/ingest/` | `task test:integration` | L4 `test:e2e`; plus `test:e2e-split` and `test:e2e-redis` when remote hot reads, late marks, flush or the WAL change. Read the [`store`](../store/SKILL.md) skill first |
| `internal/query/promql/` | `task test:integration` | L4 `test:correctness` (PromQL compliance). Read the [`query`](../query/SKILL.md) skill first |
| `internal/query/logql/`, `internal/query/traces/` | `task test:integration` | L4 `test:correctness` |
| `internal/api/` | `task test:unit`, then `task test:integration` (upstream fixtures) | L4 `test:correctness`; read [`api-contract`](../api-contract/SKILL.md) when a response changes |
| `internal/server/` | `task test:integration` | L3 `task test:l3`; L4 `test:e2e`, and `test:e2e-split` for role or split changes |
| `cmd/obsd/`, `internal/config/`, `internal/envvar/` | `task test:unit` | L3 `task test:l3` |
| `Dockerfile`, `deploy/compose/`, `deploy/config/` | none | L4 `test:e2e`, `test:e2e-split` |
| `deploy/helm/` | `uv run --no-project python tools/checkchart.py` | L4 `test:helm` |
| `examples/` | start the stack, then `examples/smoke.sh` | none |
| `internal/testutil/` | `task test:integration` | none |
| `Taskfile.yml`, `taskfiles/` | `go test ./test/taskfile/`, then the changed task itself | the level the task belongs to |
| `mise.toml` | `mise install`, then `task test:l1` | none |
| `test/perf/`, `tools/` (Python) | `task test:py`, `task lint-py` | none |
| `.github/workflows/` | `actionlint`, `zizmor --offline .github` | none |
| `go.mod` | `uv run --no-project python tools/checknotices.py` (`--write` regenerates) | none |
| Markdown only | `uv run --no-project python tools/checkdocs.py`, `uv run --no-project python tools/checklinks.py` | none |
