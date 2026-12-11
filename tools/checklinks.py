#!/usr/bin/env python3
"""Fail if a relative link in a tracked Markdown file points to a missing file.

Run from anywhere: the script works on the repository that contains it.
Links inside fenced code blocks and absolute URLs are skipped. A link with
an anchor into a Markdown file (`file.md#section`, or `#section` in the
same file) must name one of that file's headings, slugged as GitHub does.
"""

import os
import re
import subprocess
import sys
from collections.abc import Callable
from urllib.parse import unquote

LINK_RE = re.compile(r"\]\(([^)\s]+)\)")
FENCE_RE = re.compile(r"```.*?```", re.S)
HEADING_RE = re.compile(r"^#{1,6}\s+(.+?)\s*#*\s*$", re.M)


def slug(heading: str) -> str:
    """GitHub's anchor for a heading: lower case, punctuation dropped,
    spaces to hyphens. Inline code and link markup are reduced to text."""
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading).replace("`", "")
    text = re.sub(r"[^\w\- ]", "", text.lower())
    return text.replace(" ", "-")


def anchors(text: str) -> set[str]:
    """Anchors of every heading in a Markdown text; repeats get -1, -2, ..."""
    seen: dict[str, int] = {}
    out = set()
    for h in HEADING_RE.findall(FENCE_RE.sub("", text)):
        base = slug(h)
        n = seen.get(base, 0)
        seen[base] = n + 1
        out.add(base if n == 0 else f"{base}-{n}")
    return out


def read_text(path: str) -> str:
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def broken_links(
    md_path: str,
    text: str,
    exists: Callable[[str], bool] = os.path.exists,
    read: Callable[[str], str] = read_text,
) -> list[str]:
    """Relative link targets in text (from the file md_path) whose file or
    heading anchor does not exist."""
    bad = []
    for m in LINK_RE.finditer(FENCE_RE.sub("", text)):
        target = m.group(1)
        if re.match(r"^[a-z]+:", target) or target.startswith("/"):
            continue
        path, _, frag = target.partition("#")
        path = unquote(path)
        resolved = os.path.normpath(os.path.join(os.path.dirname(md_path), path)) if path else md_path
        if path and not exists(resolved):
            bad.append(target)
        elif frag and resolved.endswith(".md"):
            doc = text if not path else read(resolved)
            if frag not in anchors(doc):
                bad.append(target)
    return bad


def main() -> int:
    # The repository root is this file's parent's parent. Not `git rev-parse
    # --show-toplevel`: under a git hook GIT_DIR is set, and git then takes
    # the current directory (tools/) as the work tree.
    os.chdir(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    files = subprocess.check_output(
        ["git", "-c", "core.quotepath=off", "ls-files", "-co", "--exclude-standard", "*.md"], text=True
    ).splitlines()
    bad = 0
    for f in files:
        if not os.path.exists(f):
            continue
        with open(f, encoding="utf-8") as fh:
            for target in broken_links(f, fh.read()):
                bad += 1
                print(f"{f}: broken link {target}")
    if bad:
        print(f"{bad} broken link(s)", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
