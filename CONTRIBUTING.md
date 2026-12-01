# Contributing to obsd

GitHub Actions runs the fast checks on pull requests and on `main`. The
full Docker e2e and conformance suites run locally through `task ci`. Set
up the local hooks once and keep them green, and your pull request is ready
for review.

## Set up (once per clone)

```bash
git clone https://github.com/novirmor/obsd
cd obsd
mise install        # pins Go, task, golangci-lint, pre-commit, gitleaks…
task hooks          # installs the git hooks (pre-commit and pre-push)
```

You need [mise](https://mise.jdx.dev) (or the equivalent tools from
[`mise.toml`](mise.toml)) and Docker for the e2e suites.

## Tests

The pre-commit hook runs the static checks (L1), the pre-push hook L1 and
the in-process tests (L2, `task check`), and CI runs L1, L2 and L3 again
on every pull request. A merge into `main` needs `task ci`. When a hook
finds something, fix it and commit again.
[docs/testing.md](docs/testing.md) describes the five levels and every
suite.

Pick the level that matches your change:

- a parser fix: `task test:unit`;
- anything in `internal/store`, the engines or the server:
  `task test:integration`;
- before a merge into `main`: `task ci`.

## Conventions

- **Commits:** `feat(scope): …`, `fix(scope): …`, `perf(scope): …`,
  `test: …`, `docs: …`, `refactor: …`, one logical change per commit.
- **Language:** code, comments, commits and documentation are in English.
- **Docs:** relative Markdown links (the hook checks them); add new docs to
  the [docs index](docs/README.md).
- **Runtime knobs** are `OBSD_*` environment variables, documented in
  [docs/environment.md](docs/environment.md), not config fields.
- **Performance claims** need a balanced A/B through `test/perf/modes.py`
  ([AGENTS.md](AGENTS.md#performance-and-vps) has the method). Say in the pull
  request how you measured a number.
- **Compatibility:** the lake schema, the WAL format, the API responses and
  the `-print-config` output are contracts
  ([AGENTS.md](AGENTS.md#contracts)): change them additively and keep
  existing data working.

## Working with coding agents

[AGENTS.md](AGENTS.md) holds the rules every agent (and person) follows:
contracts, conventions, and when to read which skill. The skills in
[`.agents/skills/`](.agents/skills/) are the workflows, one directory and
`SKILL.md` each, in a format any agent can read:

- Claude Code finds them through the `.claude/skills` symlink. It reaches
  `verify`, `l4`, `perf-ab`, `docs-sync`, `store`, `query` and
  `api-contract` on its own when their case applies; type `/<name>` to
  start one yourself.
- `l5` (VPS benchmarks) and `merge-round` (gate, merge, clean up) start
  only when a maintainer types them: they cost money or change `main`.
- Other agents read the files through the table in AGENTS.md.

They work as checklists for people too: `verify` maps a changed path to
the suites it needs. A change to a workflow goes into its skill, a change
to a rule into AGENTS.md; [`docs-sync`](.agents/skills/docs-sync/SKILL.md)
lists which doc owns which fact.

## Reporting issues

Include the obsd version (`obsd_build_info` on `/metrics`), the deployment
shape (standalone or split), what you sent and what came back. The
[limitations](README.md#limitations) list the known ones.
