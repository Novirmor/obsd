"""Interleaved microbenchmark A/B between two revisions of the Go tree.

    python3 test/perf/benchab.py --base-ref HEAD~1 --count 10

Builds one test binary per benchmark package for the base revision (a detached
git worktree) and for the current working tree (tracked + untracked files;
ignored build output is excluded), runs them in alternating order so host
drift hits both sides, and feeds the raw results to benchstat.

Why: running `go test -bench` on the old tree and then on the new tree in
sequence measures the host's drift as much as the code. This is the
microbenchmark counterpart of the rotating end-to-end harness in paired.py.

benchstat needs at least 10 runs per side (ideally 20). Use --benchtime=100x
for a fast plumbing check, or a benchmark regexp to keep the run short.

Outputs (OUT defaults to bench/micro/ab-<timestamp>; bench/ is gitignored):
    base.txt, new.txt   raw benchmark lines, one run per line
    benchstat.txt       the comparison
    meta.json           revisions, flags, host and CPU-frequency state
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shutil
import socket
import subprocess as sp
import tempfile
import time
from pathlib import Path

PACKAGES = ["./internal/ingest", "./internal/store", "./internal/query/promql"]


def run(cmd: list[str], **kw) -> None:
    sp.run(cmd, check=True, **kw)


def output(cmd: list[str], cwd: Path | None = None) -> str:
    return sp.check_output(cmd, text=True, cwd=cwd).strip()


def copy_worktree(src: Path, dst: Path) -> int:
    """Copy tracked + untracked (not ignored) files, without .git.

    Ignored paths (bin/, bench/, data/) never make it in, so the
    copy stays small even with a full bench/ history on disk.
    """
    listing = output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=src,
    )
    n = 0
    for rel in filter(None, listing.split("\0")):
        s = src / rel
        if not s.is_file():
            continue  # tracked but deleted in the working tree
        d = dst / rel
        d.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(s, d)
        n += 1
    return n


def parse_env(pairs: list[str]) -> dict[str, str]:
    env: dict[str, str] = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise SystemExit(f"--base-env/--new-env want KEY=VALUE, got {pair!r}")
        env[key] = value
    return env


def build(tree: Path, packages: list[str], tmp: Path, side: str, extra_env: dict[str, str]) -> dict[str, Path]:
    bins: dict[str, Path] = {}
    for pkg in packages:
        name = pkg.removeprefix("./").replace("/", "-")
        binary = tmp / f"{side}-{name}.test"
        print(f"build {side} {pkg}", flush=True)
        run(
            ["go", "test", "-tags", "duckdb_arrow", "-c", "-o", str(binary), pkg],
            cwd=tree,
            env={**os.environ, **extra_env},
        )
        bins[pkg] = binary
    return bins


def cpu_freq_state() -> dict[str, str]:
    state: dict[str, str] = {}
    for key, path in {
        "governor": "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor",
        "epp": "/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference",
    }.items():
        with contextlib.suppress(OSError):
            state[key] = Path(path).read_text().strip()
    with contextlib.suppress(OSError):
        state["loadavg"] = Path("/proc/loadavg").read_text().split()[0]
    return state


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument(
        "--base-ref",
        required=True,
        help="git revision to compare against (HEAD~1, a branch, a tag)",
    )
    ap.add_argument("--packages", nargs="+", default=PACKAGES)
    ap.add_argument("--bench", default=".", help="passed to -test.bench")
    ap.add_argument("--count", type=int, default=10, help="runs per side (>=10, ideally 20)")
    ap.add_argument("--benchtime", default="1s", help="per-run -test.benchtime (1s, 100x)")
    ap.add_argument("--out", type=Path, help="output directory")
    ap.add_argument("--keep", action="store_true", help="keep the temporary trees and binaries")
    ap.add_argument(
        "--base-env",
        action="append",
        default=[],
        metavar="K=V",
        help="extra environment for the base side (build and run), e.g. GODEBUG=...",
    )
    ap.add_argument(
        "--new-env",
        action="append",
        default=[],
        metavar="K=V",
        help="extra environment for the new side (build and run), e.g. GOEXPERIMENT=runtimefreegc",
    )
    args = ap.parse_args()
    if args.count < 2:
        ap.error("--count must be at least 2")
    base_env, new_env = parse_env(args.base_env), parse_env(args.new_env)

    root = Path(__file__).resolve().parents[2]
    out = (args.out or root / "bench" / "micro" / time.strftime("ab-%Y%m%d-%H%M%S")).resolve()
    out.mkdir(parents=True, exist_ok=False)
    tmp = Path(tempfile.mkdtemp(prefix="obsd-benchab-"))
    base_tree, new_tree = tmp / "base", tmp / "new"
    started = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    status = 1
    try:
        base_rev = output(["git", "rev-parse", "--short", args.base_ref], cwd=root)
        print(f"base {args.base_ref} ({base_rev}) -> {base_tree}", flush=True)
        run(["git", "worktree", "add", "--detach", str(base_tree), args.base_ref], cwd=root)
        new_tree.mkdir()
        copied = copy_worktree(root, new_tree)
        print(f"working tree: {copied} files copied (uncommitted changes included)", flush=True)

        base_bins = build(base_tree, args.packages, tmp, "base", base_env)
        new_bins = build(new_tree, args.packages, tmp, "new", new_env)

        with (out / "base.txt").open("w") as base_out, (out / "new.txt").open("w") as new_out:
            for i in range(args.count):
                order = [
                    ("base", base_bins, base_out, base_env),
                    ("new", new_bins, new_out, new_env),
                ]
                if i % 2:
                    order.reverse()  # A B B A ...: drift hits both sides
                for side, bins, fh, extra_env in order:
                    for pkg, binary in bins.items():
                        r = sp.run(
                            [
                                str(binary),
                                "-test.run",
                                "^$",
                                "-test.bench",
                                args.bench,
                                "-test.benchmem",
                                "-test.count",
                                "1",
                                "-test.benchtime",
                                args.benchtime,
                            ],
                            cwd=tmp,
                            env={**os.environ, **extra_env},
                            text=True,
                            stdout=sp.PIPE,
                            stderr=sp.STDOUT,
                        )
                        if r.returncode:
                            raise RuntimeError(f"{side} {pkg} benchmark failed:\n{r.stdout[-2000:]}")
                        for line in r.stdout.splitlines():
                            if line.startswith("Benchmark"):
                                fh.write(line + "\n")
                        fh.flush()

        print("\nbenchstat base.txt new.txt", flush=True)
        r = sp.run(
            ["benchstat", "base.txt", "new.txt"],
            cwd=out,
            text=True,
            stdout=sp.PIPE,
            stderr=sp.STDOUT,
        )
        (out / "benchstat.txt").write_text(r.stdout)
        print(r.stdout)
        status = 0 if r.returncode == 0 else 1

        meta = {
            "started": started,
            "finished": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "root": str(root),
            "base_ref": args.base_ref,
            "base_rev": base_rev,
            "new_rev": output(["git", "describe", "--always", "--dirty"], cwd=root),
            "packages": args.packages,
            "bench": args.bench,
            "benchtime": args.benchtime,
            "count": args.count,
            "base_env": base_env,
            "new_env": new_env,
            "go": output(["go", "version"]),
            "host": socket.gethostname(),
            "cpus": os.cpu_count(),
            "cpu_freq": cpu_freq_state(),
        }
        (out / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
        print(f"\nraw results: {out}", flush=True)
    finally:
        try:
            sp.run(
                ["git", "worktree", "remove", "--force", str(base_tree)],
                cwd=root,
                check=False,
            )
        finally:
            if args.keep:
                print(f"kept temporary trees: {tmp}", flush=True)
            else:
                shutil.rmtree(tmp, ignore_errors=True)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
