"""Profile the whole obsd process, Go and DuckDB, through its life cycle.

    python3 test/perf/sysprofile.py OUT [--only NAME ...]

Runs obsd natively under the container limits (systemd scope, 2 CPU, 512 MiB)
and records each scenario with `perf` (DWARF stacks, so C++ and Go frames are
both named), block and mutex profiles, a heap profile, disk I/O, CPU and peak
memory. Needs linux-perf and kernel.perf_event_paranoid at 1 or lower.

Scenarios: write (4x the steady rate), reads, mixed, saturated (4x with a
dashboard), compact, recover (start after SIGKILL).
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import signal
import subprocess as sp
import sys
import time
import urllib.request
from pathlib import Path

HTTP, GRPC, OTLP, PPROF = 29090, 24317, 24318, 26060
# name -> replay flags; compact acts on the store "write" left behind.
LOADS = {
    "write": ["-steady-factor", "4", "-steady-write-only"],
    "reads": ["-steady-factor", "0"],
    "mixed": ["-steady-factor", "1"],
    "saturated": ["-steady-factor", "4"],
}
SCENARIOS = [*LOADS, "compact", "recover"]
CONFIG = """preset: small
server: {{http_listen: "127.0.0.1:{http}", otlp_grpc_listen: "127.0.0.1:{grpc}", otlp_http_listen: "127.0.0.1:{otlp}"}}
storage:
  catalog: {{type: duckdb, dsn: {data}/catalog.ducklake}}
  local_data_path: {data}/parquet
ingest: {{hot_max_bytes: 8MB, flush_interval: 5s}}
query:
  duckdb: {{threads: 2, memory_limit: 192MB, temp_directory: {data}/spill}}
  max_concurrent: 1
limits:
  per_tenant: {{max_active_series: 100000, ingest_rate_bytes: 500MB, ingest_burst_bytes: 2GB}}
"""


def get(url: str, method: str = "GET") -> bytes:
    with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=300) as r:
        return r.read()


class Server:
    """One obsd process in its own cgroup."""

    def __init__(self, out: Path, data: Path) -> None:
        self.out, self.data = out, data
        data.mkdir(parents=True, exist_ok=True)
        (data / "obsd.yaml").write_text(CONFIG.format(http=HTTP, grpc=GRPC, otlp=OTLP, data=data))
        self.start()

    def start(self, wrap: list[str] | None = None) -> float:
        env = {
            **os.environ,
            "GOMEMLIMIT": "96MiB",
            "OBSD_RESULTS_CACHE_BYTES": "0",
            "OBSD_PPROF_ADDR": f"127.0.0.1:{PPROF}",
            "OBSD_BLOCK_PROFILE_RATE": "100000",
            "OBSD_MUTEX_PROFILE_RATE": "100",
        }
        scope = ["systemd-run", "--user", "--scope", "-q", "-p", "CPUQuota=200%", "-p", "MemoryMax=512M"]
        scope += ["-p", "MemorySwapMax=0"]
        cmd = [*scope, *(wrap or []), str(self.out / "obsd"), "-config", str(self.data / "obsd.yaml")]
        begin = time.monotonic()
        with (self.data / "obsd.log").open("ab") as log:
            self.proc = sp.Popen(cmd, env=env, stdout=log, stderr=log)
        while True:
            with contextlib.suppress(OSError):
                get(f"http://127.0.0.1:{HTTP}/ready")
                break
            if self.proc.poll() is not None or time.monotonic() - begin > 120:
                raise SystemExit(f"obsd did not start: {self.data / 'obsd.log'}")
            time.sleep(0.05)
        ready = time.monotonic() - begin
        found = sp.check_output(["pgrep", "-n", "-f", f"^{self.out / 'obsd'} -config"], text=True)
        self.pid = int(found)
        path = Path(f"/proc/{self.pid}/cgroup").read_text().split("::", 1)[1].strip()
        self.cgroup = Path("/sys/fs/cgroup" + path)
        return ready

    def io(self) -> dict[str, int]:
        return {k: int(v) for k, v in re.findall(r"(\w+): (\d+)", Path(f"/proc/{self.pid}/io").read_text())}

    def cpu(self) -> float:
        return int(re.findall(r"usage_usec (\d+)", (self.cgroup / "cpu.stat").read_text())[0]) / 1e6

    def stop(self, sig: signal.Signals) -> None:
        os.kill(self.pid, sig)
        self.proc.wait(timeout=60)


class Recording:
    """perf, pprof deltas and resource counters around one phase."""

    def __init__(self, srv: Server, name: str) -> None:
        self.srv, self.dir = srv, srv.out / name
        self.dir.mkdir(exist_ok=True)
        self.contention("before")
        self.io, self.cpu, self.begin = srv.io(), srv.cpu(), time.monotonic()
        cmd = ["perf", "record", "-q", "-F", "99", "--call-graph", "dwarf,16384", "-p", str(srv.pid)]
        self.perf = sp.Popen([*cmd, "-o", str(self.dir / "perf.data")], stderr=sp.DEVNULL)

    def contention(self, when: str) -> None:
        for kind in ("block", "mutex"):
            (self.dir / f"{kind}-{when}.pprof").write_bytes(get(f"http://127.0.0.1:{PPROF}/debug/pprof/{kind}"))

    def finish(self) -> None:
        wall, cpu, io = time.monotonic() - self.begin, self.srv.cpu() - self.cpu, self.srv.io()
        self.perf.send_signal(signal.SIGINT)
        self.perf.wait(timeout=60)
        self.contention("after")
        (self.dir / "heap.pprof").write_bytes(get(f"http://127.0.0.1:{PPROF}/debug/pprof/heap"))
        status = Path(f"/proc/{self.srv.pid}/status").read_text()
        rss = {k: int(v) // 1024 for k, v in re.findall(r"(VmHWM|RssAnon|RssFile):\s+(\d+)", status)}
        written = (io["write_bytes"] - self.io["write_bytes"]) / 1e6
        facts = {
            "wall_s": round(wall, 2),
            "cpu_s": round(cpu, 2),
            "written_mb": round(written, 1),
            "read_mb": round((io["rchar"] - self.io["rchar"]) / 1e6, 1),
            "write_syscall_mb": round((io["wchar"] - self.io["wchar"]) / 1e6, 1),
            "write_calls": io["syscw"] - self.io["syscw"],
            **{k + "_mb": v for k, v in rss.items()},
        }
        (self.dir / "facts.json").write_text(json.dumps(facts, indent=1) + "\n")
        print(self.dir.name, json.dumps(facts), flush=True)


def run_load(srv: Server, name: str) -> None:
    cmd = [str(srv.out / "replay"), "-steady", str(srv.cgroup), "-base", str(int(time.time()) - 720)]
    cmd += ["-write", f"http://127.0.0.1:{HTTP}", "-grpc", f"127.0.0.1:{GRPC}", *LOADS[name]]
    rec, lines = None, []
    with sp.Popen(cmd, stdout=sp.PIPE, text=True) as load:
        assert load.stdout
        for line in load.stdout:
            lines.append(line)
            if line.startswith("PHASE") and line.endswith("\tmeasure\n"):
                rec = Recording(srv, name)
            elif line.startswith("PHASE") and rec:
                rec.finish()
    if load.returncode:
        raise SystemExit(f"{name}: load failed")
    (srv.out / name / "load.tsv").write_text("".join(lines))


def render(out: Path, name: str) -> None:
    """perf.data -> cpu.folded -> flame-NAME.html"""
    data, folded = out / name / "perf.data", out / name / "cpu.folded"
    cmd = ["perf", "script", "-i", str(data), "--no-inline", "-F", "comm,tid,period,ip,sym,dso"]
    with sp.Popen(cmd, stdout=sp.PIPE, stderr=sp.DEVNULL) as script:
        sp.run([sys.executable, "test/perf/perfstacks.py", str(folded)], stdin=script.stdout, check=True)
    page = ["--in", str(folded), "--out", str(out / f"flame-{name}.html"), "--title", f"obsd CPU: {name}"]
    sp.run([sys.executable, "test/perf/flamegraph.py", *page], check=True, stdout=sp.DEVNULL)


def recover(srv: Server) -> None:
    """Kill the server in the middle of a full-rate write and profile the next start."""
    cmd = [str(srv.out / "replay"), "-steady", str(srv.cgroup), "-base", str(int(time.time()) - 720)]
    cmd += ["-write", f"http://127.0.0.1:{HTTP}", "-grpc", f"127.0.0.1:{GRPC}", *LOADS["write"]]
    with sp.Popen(cmd, stdout=sp.PIPE, stderr=sp.PIPE, text=True) as load:
        assert load.stdout
        assert load.stderr
        for line in load.stdout:
            if line.endswith("\tmeasure\n"):
                break
        else:
            raise SystemExit("recover: the load failed\n" + load.stderr.read()[:600])
        time.sleep(4)
        srv.stop(signal.SIGKILL)
        load.kill()
    wal = sum(f.stat().st_size for f in srv.data.rglob("*") if f.is_file() and ".obsd-wal" in str(f))
    out = srv.out / "recover"
    out.mkdir(exist_ok=True)
    ready = srv.start(["perf", "record", "-q", "-F", "99", "--call-graph", "dwarf,16384", "-o", str(out / "perf.data")])
    facts = {"wal_mb": round(wal / 1e6, 1), "ready_s": round(ready, 2), "cpu_s": round(srv.cpu(), 2)}
    (out / "facts.json").write_text(json.dumps(facts, indent=1) + "\n")
    print("recover", json.dumps(facts), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("out", type=Path, help="output directory on a real disk, for example bench/sys/1")
    parser.add_argument("--only", nargs="+", choices=SCENARIOS, default=SCENARIOS)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    sp.run(["go", "build", "-tags", "duckdb_arrow", "-o", str(out / "obsd"), "./cmd/obsd"], check=True)
    sources = [str(p) for p in sorted(Path("test/perf").glob("*.go"))]
    sp.run(["go", "build", "-o", str(out / "replay"), *sources], check=True)
    wanted = [n for n in SCENARIOS if n in args.only]
    if "compact" in wanted and "write" not in wanted:
        parser.error("compact needs the store that write leaves behind")
    for name in [n for n in wanted if n in LOADS]:
        srv = Server(out, out / "data" / name)
        try:
            run_load(srv, name)
            if name == "write" and "compact" in wanted:
                rec = Recording(srv, "compact")
                get(f"http://127.0.0.1:{HTTP}/api/v1/admin/compact", "POST")
                rec.finish()
        finally:
            srv.stop(signal.SIGTERM)
    if "recover" in wanted:
        srv = Server(out, out / "data" / "recover")
        recover(srv)
        srv.stop(signal.SIGTERM)
    for name in wanted:
        render(out, name)


if __name__ == "__main__":
    main()
