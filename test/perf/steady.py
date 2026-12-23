"""Compare obsd images under one fixed ingest rate (test/perf/steady.go).

    python3 test/perf/steady.py OUT base=obsd:ab-base new=obsd:ab-new --passes 4

Each trial starts an empty standalone store. Builds run in rotated order.
Prints latency, the CPU used for the same work and the per-pass values.
"""

from __future__ import annotations

import argparse
import os
import re
import statistics as st
import subprocess as sp
import time
from pathlib import Path
from uuid import uuid4

from modes import _cgroup_paths, pass_orders

COMPOSE = [
    *("docker", "compose", "-f", "deploy/compose/docker-compose.modes.yml"),
    *("-f", "test/perf/no-results-cache.yml", "--profile", "standalone"),
]


def trial(out: Path, name: str, image: str, base: int, factor: float) -> str:
    env = {**os.environ, "OBS_MODES_IMAGE": image, "OBSD_HTTP_PORT": "0", "OBSD_GRPC_PORT": "0"}
    env["OBSD_OTLP_HTTP_PORT"] = "0"
    compose = [*COMPOSE, "-p", "obs-steady-" + uuid4().hex[:8]]

    def text(*args: str) -> str:
        return sp.check_output([*compose, *args], text=True, env=env, stderr=sp.DEVNULL).strip()

    try:
        sp.run([*compose, "up", "-d", "--no-build", "--wait", "standalone"], check=True, env=env, stderr=sp.DEVNULL)
        port = {p: text("port", "standalone", str(p)).rsplit(":", 1)[-1] for p in (9090, 4317)}
        group = _cgroup_paths([text("ps", "-q", "standalone")])[0]
        cmd = [str(out / "replay"), "-steady", str(group), "-base", str(base), "-steady-factor", str(factor)]
        cmd += ["-write", f"http://127.0.0.1:{port[9090]}", "-grpc", f"127.0.0.1:{port[4317]}"]
        result = sp.check_output(cmd, text=True, env=env)
    finally:
        sp.run([*compose, "down", "-v"], check=False, env=env, stderr=sp.DEVNULL)
    (out / f"{name}.tsv").write_text(result)
    return result


def p95(values: list[float]) -> float:
    return sorted(values)[int(0.95 * len(values))]


def report(runs: dict[str, list[str]]) -> None:
    for name, texts in runs.items():
        passes = [[float(x) for x in re.findall(r"^STEADY\t[^\t]+\t([\d.]+)", t, re.M)] for t in texts]
        cpu = [float(x) for t in texts for x in re.findall(r"^STEADY_CPU_SECONDS\t([\d.]+)", t, re.M)]
        secs = [float(x) for t in texts for x in re.findall(r"^STEADY_SECONDS\t([\d.]+)", t, re.M)]
        every = [x for p in passes for x in p]
        print(
            f"{name}: n {len(every)}  median {st.median(every):.1f} ms  p95 {p95(every):.1f} ms  CPU {st.median(cpu):.2f} s"
        )
        print(
            f"  per pass: median {[round(st.median(p), 1) for p in passes]}  p95 {[round(p95(p), 1) for p in passes]}"
        )
        print(f"  CPU s {cpu}  wall s {secs}")
        for key in ("grouped rate", "log count", "service", "span tag", "event tag"):
            v = [float(x) for t in texts for x in re.findall(rf"^STEADY\t{key}\t([\d.]+)", t, re.M)]
            print(f"  {key:13} median {st.median(v):6.1f}  p95 {p95(v):6.1f}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="new output directory")
    parser.add_argument("stages", nargs="+", help="name=image")
    parser.add_argument("--passes", type=int, default=4)
    parser.add_argument("--factor", type=float, default=1, help="ingest rate; 4 saturates 2 CPUs, 0 is reads only")
    args = parser.parse_args()
    args.out.mkdir(parents=True)
    out = args.out.resolve()
    sources = [str(p) for p in sorted(Path("test/perf").glob("*.go"))]
    sp.run(["go", "build", "-o", str(out / "replay"), *sources], check=True)
    images = dict(s.split("=", 1) for s in args.stages)
    runs: dict[str, list[str]] = {name: [] for name in images}
    base = int(time.time()) - 720
    for i, order in enumerate(pass_orders(list(images), args.passes, images), 1):
        for name in order:
            print("Running", i, name, flush=True)
            runs[name].append(trial(out, f"{i}-{name}", images[name], base, args.factor))
    report(runs)


if __name__ == "__main__":
    main()
