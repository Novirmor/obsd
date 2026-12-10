#!/usr/bin/env python3
"""Fail when a non-test Go file grows past MAX_LINES.

A file that size has usually taken on a second job; split it by
responsibility (see AGENTS.md). Run from anywhere: the script works on the
repository that contains it.
"""

import os
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

MAX_LINES = 600


def read_file(path: str) -> str:
    return Path(path).read_text(encoding="utf-8")


def too_long(paths: list[str], read: Callable[[str], str] = read_file) -> list[tuple[str, int]]:
    """Non-test Go files among paths with more than MAX_LINES lines."""
    out = []
    for p in paths:
        if not p.endswith(".go") or p.endswith("_test.go"):
            continue
        n = read(p).count("\n")
        if n > MAX_LINES:
            out.append((p, n))
    return out


def main() -> int:
    # The repository root is this file's parent's parent. Not `git rev-parse
    # --show-toplevel`: under a git hook GIT_DIR is set, and git then takes
    # the current directory (tools/) as the work tree.
    os.chdir(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    files = subprocess.check_output(["git", "ls-files", "-co", "--exclude-standard", "*.go"], text=True).splitlines()
    bad = too_long([f for f in files if os.path.exists(f)])
    for p, n in bad:
        print(f"{p}: {n} lines, more than {MAX_LINES}; split it by responsibility")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
