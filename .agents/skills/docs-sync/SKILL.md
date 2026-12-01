---
name: docs-sync
description: Keeps obsd's docs in step with a behaviour change, each fact in the one doc that owns it. Use after adding, renaming or removing an environment variable, metric, endpoint, config key, task, test level or contract, and when writing or moving a doc.
---

`tools/checkdocs.py` (L1) catches missing names: environment variables,
metrics and task names. This skill covers what it cannot judge: which doc
owns a fact, the wording, and copies that drifted.

## Owners

| Fact | Owner |
|---|---|
| `OBSD_*` variable: default, meaning, validation | `docs/environment.md` |
| `obsd_*` metric | `docs/configuration.md` (Self metrics) |
| Endpoint, health check, operations | `docs/configuration.md` (Operations endpoints); `SECURITY.md` when it needs network protection |
| Config key, preset value, role | `docs/configuration.md` |
| Task, test level, suite | `docs/testing.md` |
| Data flow, durability, deployment shapes | `docs/architecture.md` |
| PromQL, LogQL, Jaeger, OTLP coverage | `docs/query-languages.md` |
| Contract (schema, WAL, API bytes, `-print-config`) | `AGENTS.md` (Contracts) |
| Agent workflow | `AGENTS.md`, or the skill in `.agents/skills/` |
| User-visible change | `CHANGELOG.md`, `[Unreleased]` |
| A new doc | an entry in `docs/README.md` |

## Steps

1. **List the facts** the change adds, renames or removes, each with its
   exact name. Done when every user-visible name in the diff is on the
   list.
2. **Update the owner** of each fact. Done when each owner states the
   current behaviour.
3. **Hunt copies.** Search every Markdown file for each name and for the
   old wording (`git grep -n <name> -- '*.md'`). Replace each restated copy
   with a link to the owner; keep a name only where a doc uses it.
   Dated reports and `CHANGELOG.md` releases keep their text. Done when
   the search finds each name only in its owner, in links to it, and in
   historical text.
4. **Edit for the reader.** Docs for people: state the behaviour, name who
   does what, numbers with units. `AGENTS.md` and skills: load the
   `writing-for-agents` skill when your tool has it.
5. **Check:** `uv run --no-project python tools/checkdocs.py` and
   `uv run --no-project python tools/checklinks.py`. Done when both exit 0.
