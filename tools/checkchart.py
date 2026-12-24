#!/usr/bin/env python3
"""Check the Helm chart without a cluster (L1).

Lints and renders the chart with each file in its ci/ directory, requires its
versions to match the source, and requires settings that cannot work to be
refused. `task test:helm` installs the same files on a kind cluster.
"""

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHART = ROOT / "deploy/helm/obsd"

SPLIT = ["mode=split", "postgres.existingSecret=pg", "s3.bucket=b", "s3.endpoint=e:9000", "s3.existingSecret=s"]

# Values that must be refused, and a part of the message.
REFUSED = {
    "needs postgres.existingSecret": ["mode=split"],
    "needs s3.bucket": ["mode=split", "postgres.existingSecret=pg"],
    "needs s3.endpoint": ["s3.bucket=b"],
    "needs s3.existingSecret": ["s3.bucket=b", "s3.endpoint=e:9000"],
    "more than one ingester needs valkey.address": [*SPLIT, "ingester.replicas=2"],
    "walBackend redis needs valkey.address": [*SPLIT, "ingester.walBackend=redis"],
    "/s3/endpoint": ["s3.endpoint=https://e:9000"],
    "/config/server": ["config.server.http_listen=:1"],
    "/standalone/roles": ["standalone.roles={query}"],
}


def helm(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["helm", *args], cwd=ROOT, capture_output=True, text=True, check=False)


def check_versions(chart: str, source: str) -> list[str]:
    """The chart version and appVersion equal the release in the Go source."""
    found = re.search(r'^var Version = "(.+)"$', source, re.M)
    if not found:
        return ["internal/server/server.go: no Version"]
    errors = []
    for key in ("version", "appVersion"):
        value = re.search(rf'^{key}: "?([^"\n]+)"?$', chart, re.M)
        if not value or value[1] != found[1]:
            errors.append(f"Chart.yaml: {key} must be {found[1]}, as in internal/server/server.go")
    return errors


def check_rendering() -> list[str]:
    errors = []
    for values in sorted((CHART / "ci").glob("*.yaml")):
        for command in (["lint", "--strict", str(CHART)], ["template", "obsd", str(CHART)]):
            result = helm(*command, "-f", str(values))
            if result.returncode:
                errors.append(f"helm {command[0]} with ci/{values.name}:\n{result.stdout}{result.stderr}")
    return errors


def check_refusals() -> list[str]:
    errors = []
    for message, settings in REFUSED.items():
        result = helm("template", "obsd", str(CHART), *(arg for s in settings for arg in ("--set", s)))
        # Helm versions write schema paths as /s3/endpoint or s3.endpoint.
        text = result.stderr.replace(".", "/") if message.startswith("/") else result.stderr
        if result.returncode == 0:
            errors.append(f"the chart accepts {settings}; want an error with {message!r}")
        elif message.lstrip("/") not in text:
            errors.append(f"the chart refuses {settings} without {message!r}:\n{result.stderr}")
    return errors


def main() -> int:
    chart = (CHART / "Chart.yaml").read_text(encoding="utf-8")
    source = (ROOT / "internal/server/server.go").read_text(encoding="utf-8")
    errors = check_versions(chart, source) + check_rendering() + check_refusals()
    for e in errors:
        print(e)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
