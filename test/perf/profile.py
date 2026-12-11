"""Capture a pprof + execution-trace bundle from a running obsd.

Arm the listener first (it is an environment switch, not a config field):

    OBSD_PPROF_ADDR=127.0.0.1:6060 ./bin/obsd -config deploy/config/local.yaml

Then, under the load you care about:

    python3 test/perf/profile.py --name mixed
    go tool pprof -http=:0 bench/profiles/mixed/cpu.pprof

Over an SSH tunnel (a bench host, a container on another machine):

    ssh -N -L 6060:127.0.0.1:6060 bench-host &
    python3 test/perf/profile.py --name vps --addr http://127.0.0.1:6060

Mutex and block profiles stay empty until the process arms them: start obsd
with OBSD_MUTEX_PROFILE_RATE=1 / OBSD_BLOCK_PROFILE_RATE=1
(docs/environment.md). Go 1.27 adds /debug/pprof/goroutineleak.

The bundle includes meta.json (revision, host, CPU-frequency state), so a
profile is traceable back to the exact tree and machine it came from.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess as sp
import time
import urllib.error
import urllib.request
from pathlib import Path

# name -> (path template, file extension); debug=2 endpoints are text.
PROFILES = {
    "cpu": ("/debug/pprof/profile?seconds={seconds}", ".pprof"),
    "heap": ("/debug/pprof/heap", ".pprof"),
    "allocs": ("/debug/pprof/allocs", ".pprof"),
    "goroutine": ("/debug/pprof/goroutine?debug=2", ".txt"),
    "block": ("/debug/pprof/block", ".pprof"),
    "mutex": ("/debug/pprof/mutex", ".pprof"),
    "threadcreate": ("/debug/pprof/threadcreate", ".pprof"),
    "goroutineleak": ("/debug/pprof/goroutineleak?debug=1", ".txt"),
}


def fetch(addr: str, path: str, timeout: float) -> bytes | None:
    url = addr.rstrip("/") + path
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None  # endpoint absent on this Go version/process
        raise RuntimeError(f"{url}: {e}") from e


def host_facts() -> dict[str, str]:
    facts: dict[str, str] = {}
    for key, path in {
        "host": "/proc/sys/kernel/hostname",
        "governor": "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor",
        "epp": "/sys/devices/system/cpu/cpu0/cpufreq/energy_performance_preference",
    }.items():
        with contextlib.suppress(OSError):
            facts[key] = Path(path).read_text().strip()
    for key, cmd in {
        "go": ["go", "version"],
        "revision": ["git", "describe", "--always", "--dirty"],
    }.items():
        with contextlib.suppress(OSError, sp.CalledProcessError):
            facts[key] = sp.check_output(cmd, text=True, stderr=sp.DEVNULL).strip()
    with contextlib.suppress(OSError):
        facts["loadavg"] = Path("/proc/loadavg").read_text().strip()
    return facts


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument(
        "--addr",
        default=os.environ.get("PPROF", "http://127.0.0.1:6060"),
        help="pprof base URL (env PPROF; default http://127.0.0.1:6060)",
    )
    ap.add_argument("--name", help="bundle name (default profile-<timestamp>)")
    ap.add_argument("--out", type=Path, default=Path("bench/profiles"), help="parent directory")
    ap.add_argument("--seconds", type=int, default=30, help="CPU profile duration")
    ap.add_argument("--trace-seconds", type=float, default=5, help="execution trace duration")
    ap.add_argument("--no-trace", action="store_true", help="skip the execution trace")
    ap.add_argument(
        "--skip",
        default="",
        help="comma-separated profile names to skip (e.g. allocs,threadcreate)",
    )
    ap.add_argument(
        "--analyze",
        action="store_true",
        help="generate interactive flame graphs, .folded stacks, and summary.md after capture",
    )
    args = ap.parse_args()

    name = args.name or time.strftime("profile-%Y%m%d-%H%M%S")
    out = (args.out / name).resolve()
    out.mkdir(parents=True, exist_ok=False)
    skip = {s.strip() for s in args.skip.split(",") if s.strip()}
    captured: dict[str, dict[str, object]] = {}

    for profile, (template, ext) in PROFILES.items():
        if profile in skip:
            continue
        path = template.format(seconds=args.seconds)
        timeout = args.seconds + 60 if profile == "cpu" else 60
        print(f"{profile:<13} {args.addr}{path}", flush=True)
        started = time.time()
        try:
            data = fetch(args.addr, path, timeout)
        except OSError as e:
            raise SystemExit(f"{profile}: {e}\nis obsd running with OBSD_PPROF_ADDR, and is the tunnel up?") from e
        if data is None:
            print(f"{profile:<13} endpoint not present (older Go), skipped")
            continue
        dest = out / f"{profile}{ext}"
        dest.write_bytes(data)
        captured[profile] = {
            "file": dest.name,
            "bytes": len(data),
            "seconds": round(time.time() - started, 2),
        }
        if profile in {"block", "mutex"} and len(data) < 1024:
            print(f"{profile:<13} captured, but empty: arm OBSD_{profile.upper()}_PROFILE_RATE=1")

    if not args.no_trace:
        print(f"{'trace':<13} {args.addr}/debug/pprof/trace?seconds={args.trace_seconds}", flush=True)
        data = fetch(
            args.addr,
            f"/debug/pprof/trace?seconds={args.trace_seconds}",
            args.trace_seconds + 60,
        )
        if data:
            (out / "trace.out").write_bytes(data)
            captured["trace"] = {"file": "trace.out", "bytes": len(data)}

    meta = {
        "captured_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "addr": args.addr,
        "seconds": args.seconds,
        "trace_seconds": None if args.no_trace else args.trace_seconds,
        "host": host_facts(),
        "profiles": captured,
    }
    (out / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")

    rel = out.relative_to(Path.cwd()) if out.is_relative_to(Path.cwd()) else out
    print(f"\nbundle: {rel}")
    print("\nopen with (add ./bin/obsd before the profile for -list/-disasm):")
    print(f"  go tool pprof -http=:0 {rel}/cpu.pprof")
    print(f"  go tool pprof -http=:0 -sample_index=alloc_space {rel}/allocs.pprof")
    print(f"  go tool pprof -http=:0 -diff_base=OLD/heap.pprof {rel}/heap.pprof")
    if (out / "trace.out").exists():
        print(f"  go tool trace {rel}/trace.out")
    if args.analyze:
        import analyze

        analyze.analyze_bundle(out, out=out)
        print(f"  dashboard: {rel}/index.html")
    else:
        print(f"  task perf:analyze DIR={rel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
