#!/usr/bin/env python3
"""Fail when the docs and the code disagree on names.

Checks, each against the code as the source of truth:
- every OBSD_* variable read by non-test Go code is in docs/environment.md;
- every OBSD_* variable in docs/environment.md is still used somewhere
  (Go, Python, shell, YAML, Dockerfile);
- every `task <name>` written in a tracked Markdown file names a real task
  (`task --list-all --json`);
- every obsd_* metric in non-test Go code is in docs/configuration.md.

Run from anywhere: the script works on the repository that contains it.
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ENV_DOC = Path("docs/environment.md")
METRICS_DOC = Path("docs/configuration.md")
# Dated or recorded text keeps the names it was written with.
HISTORICAL = {"CHANGELOG.md", "test/upstream/testdata/SOURCES.md"}

ENV_RE = re.compile(r"\bOBSD_[A-Z0-9_]+\b")
METRIC_RE = re.compile(r"\bobsd_[a-z0-9_]+\b")
# `task name ...` in inline code, or a command line in a fenced block. A
# name ending in ":" (`task vps:*`) refers to a whole namespace.
TASK_INLINE_RE = re.compile(r"`task ([a-z0-9][a-z0-9:_-]*)")
TASK_LINE_RE = re.compile(r"^\s*(?:\$\s*)?task ([a-z0-9][a-z0-9:_-]*)", re.M)
FENCE_RE = re.compile(r"```.*?```", re.S)


def git_files(*patterns: str) -> list[Path]:
    out = subprocess.check_output(
        ["git", "-c", "core.quotepath=off", "ls-files", "-co", "--exclude-standard", *patterns], text=True
    )
    return [Path(f) for f in out.splitlines() if os.path.exists(f)]


def names_in(files: list[Path], pattern: re.Pattern[str]) -> set[str]:
    found: set[str] = set()
    for f in files:
        found |= set(pattern.findall(f.read_text(encoding="utf-8", errors="replace")))
    return found


def go_code() -> list[Path]:
    return [f for f in git_files("*.go") if not f.name.endswith("_test.go")]


def check_env() -> list[str]:
    documented = names_in([ENV_DOC], ENV_RE)
    errors = [
        f"{ENV_DOC}: {v} is read by the code but not documented"
        for v in sorted(names_in(go_code(), ENV_RE) - documented)
    ]
    used = names_in(
        [
            f
            for f in git_files("*.go", "*.py", "*.sh", "*.yml", "*.yaml", "Dockerfile*")
            if not str(f).startswith("docs/")
        ],
        ENV_RE,
    )
    errors += [f"{ENV_DOC}: {v} is documented but nothing uses it" for v in sorted(documented - used)]
    return errors


def known_tasks() -> set[str]:
    out = subprocess.check_output(["task", "--list-all", "--json"], text=True)
    names: set[str] = set()
    for t in json.loads(out)["tasks"]:
        names.add(t["name"])
        names.update(t.get("aliases") or [])
    return names


def task_refs(text: str) -> set[str]:
    """Task names a Markdown text runs: inline `task x`, or a `task x` line
    in a fenced block. Namespace references (`task vps:*`) are skipped."""
    found = set(TASK_INLINE_RE.findall(text))
    for block in FENCE_RE.findall(text):
        found |= set(TASK_LINE_RE.findall(block))
    return {n for n in found if not n.endswith(":")}


def check_tasks() -> list[str]:
    tasks = known_tasks()
    errors = []
    for f in git_files("*.md"):
        if str(f) in HISTORICAL:
            continue
        for name in sorted(task_refs(f.read_text(encoding="utf-8")) - tasks):
            errors.append(f"{f}: `task {name}` names no task")
    return errors


def check_metrics() -> list[str]:
    documented = names_in([METRICS_DOC], METRIC_RE)
    emitted = names_in([f for f in go_code() if str(f).startswith(("internal/", "cmd/"))], METRIC_RE)
    return [f"{METRICS_DOC}: metric {m} is emitted but not documented" for m in sorted(emitted - documented)]


def main() -> int:
    # The repository root is this file's parent's parent. Not `git rev-parse
    # --show-toplevel`: under a git hook GIT_DIR is set, and git then takes
    # the current directory (tools/) as the work tree.
    os.chdir(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    errors = check_env() + check_tasks() + check_metrics()
    for e in errors:
        print(e)
    if errors:
        print(f"{len(errors)} docs/code mismatch(es)", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
