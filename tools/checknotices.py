#!/usr/bin/env python3
"""Check that THIRD_PARTY_NOTICES.md lists the modules the binaries contain (L1).

Every module linked into obsd or obsgen needs a row whose source link names the
version in go.mod. `--write` regenerates the table with go-licenses.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NOTICES = ROOT / "THIRD_PARTY_NOTICES.md"
SELF = "github.com/novirmor/obsd"
COMMANDS = ["./cmd/obsd", "./cmd/obsgen"]
HEADER = "| Module | License | Source |\n|---|---|---|\n"


def version_token(version: str) -> str:
    """The part of a module version that a source link contains."""
    pseudo = re.search(r"-(?:0\.)?\d{14}-([0-9a-f]{8})[0-9a-f]{4}$", version)
    return pseudo.group(1) if pseudo else version.removesuffix("+incompatible")


def check(modules: dict[str, str], notices: str) -> list[str]:
    rows = re.findall(r"^\| (\S+) \| .+? \| (\S+) \|$", notices, re.M)
    errors = []
    for module, version in sorted(modules.items()):
        links = [link for name, link in rows if name == module or name.startswith(module + "/")]
        if not links:
            errors.append(f"{module} {version} is not listed")
        elif not any(link == "Unknown" or version_token(version) in link for link in links):
            errors.append(f"{module} is listed with another version than {version}")
    return errors


def linked_modules() -> dict[str, str]:
    form = "{{with .Module}}{{.Path}} {{.Version}}{{end}}"
    out = subprocess.run(
        ["go", "list", "-tags", "duckdb_arrow", "-deps", "-f", form, *COMMANDS],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, "GOOS": "linux", "GOARCH": "amd64", "CGO_ENABLED": "1"},  # as listed
    ).stdout
    return dict(line.split() for line in out.splitlines() if line and not line.startswith(SELF))


def regenerate() -> None:
    out = subprocess.run(
        ["go", "run", "github.com/google/go-licenses@v1.6.0", "report", *COMMANDS],
        cwd=ROOT,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        env={**os.environ, "GOFLAGS": "-tags=duckdb_arrow"},
    ).stdout
    rows = [line.rsplit(",", 2) for line in out.splitlines() if not line.startswith(SELF)]
    table = "".join(f"| {name} | {license_} | {link} |\n" for name, link, license_ in rows)
    head, _ = NOTICES.read_text().split(HEADER, 1)
    NOTICES.write_text(head + HEADER + table)


def main() -> int:
    if "--write" in sys.argv[1:]:
        regenerate()
    errors = check(linked_modules(), NOTICES.read_text())
    for error in errors:
        print(f"THIRD_PARTY_NOTICES.md: {error}")
    if errors:
        print("run: python tools/checknotices.py --write")
    return bool(errors)


if __name__ == "__main__":
    sys.exit(main())
