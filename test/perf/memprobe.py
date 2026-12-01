"""Memory breakdown of one standalone obsd under the replay.

Run from the repo root: python3 test/perf/memprobe.py OUT IMAGE [ENV=VALUE ...]
Samples the container's cgroup (anon, page cache, kernel), the Go runtime and
DuckDB's memory by tag every 0.5 s, and prints the breakdown at the peak
working set (memory.current - inactive_file, as modes.py counts it) and the
maximum of each component per phase.
"""

import csv
import json
import os
import re
import subprocess as sp
import sys
import threading
import time
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4


def main(out, image, extra):
    out.mkdir(parents=True, exist_ok=False)
    sp.run(["go", "build", "-o", str(out / "replay"), "./test/perf"], check=True)
    env = dict(
        os.environ,
        OBS_MODES_IMAGE=image,
        OBSD_HTTP_PORT="127.0.0.1:0",
        OBSD_GRPC_PORT="127.0.0.1:0",
        OBSD_OTLP_HTTP_PORT="127.0.0.1:0",
    )
    for kv in extra:
        k, v = kv.split("=", 1)
        env[k] = v
    c = [
        "docker",
        "compose",
        "-f",
        "deploy/compose/docker-compose.modes.yml",
        "-p",
        "obs-mem-" + uuid4().hex[:8],
        "--profile",
        "standalone",
    ]
    override = None
    if extra:
        # Pass extra env to the obsd container through an override file.
        override = out / "override.yml"
        envs = {k: v for k, v in (kv.split("=", 1) for kv in extra) if k.startswith(("OBSD_", "GO", "MALLOC_"))}
        envs.setdefault("GOMEMLIMIT", "96MiB")
        override.write_text(
            "services:\n  standalone:\n    environment:\n"
            + "".join(f"      {k}: {json.dumps(v)}\n" for k, v in envs.items())
        )
        c[3:4] = ["deploy/compose/docker-compose.modes.yml", "-f", str(override)]
    try:
        sp.run(c + ["up", "-d", "--no-build", "--wait"], env=env, check=True, stdout=sp.DEVNULL, stderr=sp.DEVNULL)

        def port(p):
            return sp.check_output(c + ["port", "standalone", p], env=env, text=True).strip().split(":")[-1]

        http, grpc = f"http://127.0.0.1:{port('9090')}", f"127.0.0.1:{port('4317')}"
        cid = sp.check_output(c + ["ps", "-q", "standalone"], env=env, text=True).strip()
        pid = sp.check_output(["docker", "inspect", "-f", "{{.State.Pid}}", cid], text=True).strip()
        cg = Path(
            "/sys/fs/cgroup"
            + next(line[3:] for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines() if line.startswith("0::"))
        )
        rows, stop = [], threading.Event()

        def sample():
            while not stop.is_set():
                st = dict(line.split() for line in (cg / "memory.stat").read_text().splitlines())
                cur = int((cg / "memory.current").read_text())
                r = {
                    "t": time.time(),
                    "ws": cur - int(st["inactive_file"]),
                    "anon": int(st["anon"]),
                    "file_active": int(st["active_file"]),
                    "kernel": int(st.get("kernel", 0)),
                }
                try:
                    with urlopen(http + "/metrics", timeout=2) as resp:
                        for line in resp.read().decode().splitlines():
                            m = re.match(
                                r'(obsd_go_memory_mapped_bytes|obsd_go_heap_objects_bytes|obsd_duckdb_memory_bytes\{tag="([^"]+)"\}) ([0-9.e+]+)',
                                line,
                            )
                            if m:
                                key = ("duck_" + m.group(2)) if m.group(2) else m.group(1).replace("obsd_", "")
                                r[key] = int(float(m.group(3)))
                except OSError:
                    pass
                rows.append(r)
                time.sleep(0.5)

        th = threading.Thread(target=sample)
        th.start()
        with (out / "replay.tsv").open("w") as f:
            sp.run(
                [str(out / "replay"), "-mode", "standalone", "-write", http, "-read", http, "-grpc", grpc],
                stdout=f,
                stderr=sp.STDOUT,
                check=True,
            )
        stop.set()
        th.join()
    finally:
        sp.run(c + ["down", "-v"], env=env, stdout=sp.DEVNULL, stderr=sp.DEVNULL)
    phases = [
        (float(line.split("\t")[1]), line.split("\t")[2].strip())
        for line in (out / "replay.tsv").read_text().splitlines()
        if line.startswith("PHASE")
    ]
    keys = sorted({k for r in rows for k in r} - {"t"})
    with (out / "memory.csv").open("w") as f:
        w = csv.DictWriter(f, ["t", "phase", *keys])
        w.writeheader()
        for r in rows:
            r["phase"] = next((p for ts, p in reversed(phases) if ts <= r["t"]), "start")
            w.writerow(r)

    def mib(v):
        return f"{v / 2**20:7.1f}"

    peak = max(rows, key=lambda r: r["ws"])
    print(f"peak working set {mib(peak['ws'])} MiB in phase {peak['phase']}:")
    for k in keys:
        if k != "ws" and peak.get(k):
            print(f"  {k:28} {mib(peak[k])} MiB")
    print("\nmax per phase (MiB):")
    shown = [
        k
        for k in keys
        if any(r.get(k) for r in rows) and (not k.startswith("duck_") or max(r.get(k, 0) for r in rows) > 2**20)
    ]
    print("  " + "phase".ljust(14) + "".join(k[:12].rjust(13) for k in shown))
    for _, p in phases:
        sel = [r for r in rows if r["phase"] == p]
        if sel:
            print("  " + p.ljust(14) + "".join(mib(max(r.get(k, 0) for r in sel)).rjust(13) for k in shown))


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(), sys.argv[2], sys.argv[3:])
