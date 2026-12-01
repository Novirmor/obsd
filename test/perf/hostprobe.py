"""Host fingerprint for a measurement session.

    python3 test/perf/hostprobe.py [--out FILE] [--seconds N] [--workdir DIR]

Prints `key<TAB>value` lines describing what makes this host's numbers move:
CPU model/topology and frequency spread, steal time (noisy neighbours), the
perf/PMU situation, fsync and write latency (the WAL's ACK path pays these),
cgroup/docker versions, and the coefficient of variation of a fixed CPU loop.

Run it at the start of a session and keep the output next to the run
(docs/vps-benchmark-host.md). It does not modify anything:
the write probes go to a temporary file under --workdir (default /var/tmp).
Warnings go to stderr, so stdout stays a clean TSV.
"""

import argparse
import os
import platform
import shutil
import statistics
import subprocess as sp
import sys
import time
from contextlib import ExitStack


def run(*cmd):
    try:
        return sp.run(cmd, capture_output=True, text=True, timeout=120)
    except (OSError, sp.TimeoutExpired) as e:
        return sp.CompletedProcess(cmd, 1, "", str(e))


def read_first(*paths):
    for p in paths:
        try:
            with open(p) as f:
                return f.read().strip()
        except OSError:
            continue
    return ""


def cpu_stat():
    """The `cpu` and `cpuN` lines of /proc/stat as {name: [fields]}."""
    out = {}
    with open("/proc/stat") as f:
        for line in f:
            parts = line.split()
            if parts and parts[0].startswith("cpu"):
                out[parts[0]] = [int(x) for x in parts[1:]]
    return out


def steal_window(seconds):
    a = cpu_stat()
    time.sleep(seconds)
    b = cpu_stat()
    total_pct = 0.0
    worst_name, worst_pct = "-", 0.0
    for name in a.keys() & b.keys():
        d = [y - x for x, y in zip(a[name], b[name], strict=False)]
        total = sum(d) or 1
        # user nice system idle iowait irq softirq steal
        pct = 100.0 * d[7] / total
        if name == "cpu":
            total_pct = pct
        elif pct > worst_pct:
            worst_name, worst_pct = name, pct
    return total_pct, worst_name, worst_pct


def cpu_info():
    model, mhz, flags = "?", [], set()
    with open("/proc/cpuinfo") as f:
        for line in f:
            k, _, v = line.partition(":")
            k = k.strip()
            if k == "model name" and model == "?":
                model = v.strip()
            elif k == "cpu MHz":
                mhz.append(float(v))
            elif k == "flags":
                flags = set(v.split())
    return model, mhz, flags


def freq_spread():
    samples = []
    for _ in range(15):
        _, mhz, _ = cpu_info()
        if mhz:
            samples.append(statistics.mean(mhz))
        time.sleep(0.1)
    return samples


def pct(values, q):
    s = sorted(values)
    i = min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))
    return s[i]


def sync_probe(dirname, sync, n=200):
    path = os.path.join(dirname, "hostprobe-fsync")
    ds = []
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        blob = b"x" * 4096
        for _ in range(n):
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, blob)
            t = time.perf_counter()
            sync(fd)
            ds.append((time.perf_counter() - t) * 1e3)
    finally:
        os.close(fd)
        os.unlink(path)
    return ds


def write_throughput(dirname, mib=128):
    path = os.path.join(dirname, "hostprobe-write")
    chunk = b"\0" * (1 << 20)
    t = time.perf_counter()
    with open(path, "wb") as f:
        for _ in range(mib):
            f.write(chunk)
        f.flush()
        os.fsync(f.fileno())
    dt = time.perf_counter() - t
    os.unlink(path)
    return mib / dt


def cpu_noise(trials=15):
    # A fixed integer loop: no allocation in the hot part, ~150 ms per trial.
    n = 300_000

    def work():
        acc = 0
        for i in range(n):
            acc = (acc + i * i) % 1_000_003
        return acc

    work()  # warm
    t = time.perf_counter()
    work()
    per = time.perf_counter() - t
    n = max(1, int(n * 0.15 / max(per, 1e-6)))
    samples = []
    for _ in range(trials):
        t = time.perf_counter()
        work()
        samples.append(time.perf_counter() - t)
    mean = statistics.mean(samples)
    return mean, statistics.pstdev(samples) / mean * 100.0, min(samples), max(samples)


def probe_cpu(row, seconds):
    row("probe.time", time.strftime("%Y-%m-%dT%H:%M:%S%z"))
    row("host.kernel", platform.release())
    row("host.os", read_first("/etc/os-release").replace("\n", " "))
    row("host.cpus", os.cpu_count())
    model, mhz, flags = cpu_info()
    row("cpu.model", model)
    if mhz:
        row("cpu.mhz_first_core", f"{mhz[0]:.0f}")
    spread = freq_spread()
    if spread:
        row("cpu.mhz_spread", f"{min(spread):.0f}..{max(spread):.0f}")
    row("cpu.smt", "yes" if "ht" in flags else "no")
    row("cpu.hypervisor", "yes" if "hypervisor" in flags else "no")
    for key, path in (
        ("cpu.governor", "/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        ("cpu.driver", "/sys/devices/system/cpu/cpu0/cpufreq/scaling_driver"),
        ("cpu.boost", "/sys/devices/system/cpu/cpufreq/boost"),
    ):
        v = read_first(path)
        if v:
            row(key, v)
    total, worst_name, worst_pct = steal_window(seconds)
    row("cpu.steal_pct", f"{total:.3f}")
    row("cpu.steal_worst", f"{worst_name} {worst_pct:.3f}")
    row("thp", read_first("/sys/kernel/mm/transparent_hugepage/enabled") or "?")
    mem = read_first("/proc/meminfo").split("\n")[0].split()
    if len(mem) >= 2:
        row("mem.total_kb", mem[-2])
    return total


def probe_tooling(row):
    perf = shutil.which("perf")
    row("perf.binary", perf or "missing")
    row("perf.paranoid", read_first("/proc/sys/kernel/perf_event_paranoid") or "?")
    row("perf.kptr_restrict", read_first("/proc/sys/kernel/kptr_restrict") or "?")
    hw_ok = None
    if perf:
        sw = run(perf, "stat", "-e", "task-clock", "true")
        row("perf.software_events", "ok" if sw.returncode == 0 else "fail")
        hw = run(perf, "stat", "-e", "cycles,instructions,cache-misses", "true")
        txt = hw.stdout + hw.stderr
        hw_ok = hw.returncode == 0 and "not supported" not in txt and "<not counted>" not in txt
        row("perf.hardware_pmu", "ok" if hw_ok else "unavailable")
    row("valgrind.version", (run("valgrind", "--version").stdout or "missing").split("\n")[0])
    row("gungraun_runner", "yes" if shutil.which("gungraun-runner") else "missing")
    row("hyperfine", (run("hyperfine", "--version").stdout.strip() or "missing"))
    valgrind_ok = shutil.which("valgrind") is not None
    row("cgroup.fs", run("stat", "-fc", "%T", "/sys/fs/cgroup").stdout.strip() or "?")
    dv = run("docker", "version", "--format", "{{.Server.Version}}")
    row("docker.server", dv.stdout.strip() if dv.returncode == 0 else "unavailable")
    dc = run("docker", "compose", "version", "--short")
    row("docker.compose", dc.stdout.strip() if dc.returncode == 0 else "unavailable")
    return perf, hw_ok, valgrind_ok


def probe_disk_and_noise(row, workdir):
    try:
        fs = sync_probe(workdir, os.fsync)
        fd = sync_probe(workdir, os.fdatasync)
        row("fsync.ms_p50", f"{pct(fs, 0.50):.3f}")
        row("fsync.ms_p95", f"{pct(fs, 0.95):.3f}")
        row("fsync.ms_max", f"{max(fs):.3f}")
        row("fdatasync.ms_p50", f"{pct(fd, 0.50):.3f}")
        row("fdatasync.ms_p95", f"{pct(fd, 0.95):.3f}")
        row("write.mib_s", f"{write_throughput(workdir):.0f}")
    except OSError as e:
        row("fsync.error", str(e))

    mean, cv, lo, hi = cpu_noise()
    row("cpu_loop.mean_ms", f"{mean * 1e3:.3f}")
    row("cpu_loop.cv_pct", f"{cv:.2f}")
    row("cpu_loop.min_ms", f"{lo * 1e3:.3f}")
    row("cpu_loop.max_ms", f"{hi * 1e3:.3f}")
    return cv


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=str, default=None, help="also write the TSV here (stdout is always written)")
    ap.add_argument("--seconds", type=float, default=2.0, help="steal sampling window")
    ap.add_argument("--workdir", default="/var/tmp", help="where the write probes live")
    args = ap.parse_args()

    def warn(msg):
        print(f"WARN\t{msg}", file=sys.stderr)

    with ExitStack() as stack:
        out_fh = stack.enter_context(open(args.out, "w", encoding="utf-8")) if args.out else None

        def row(key, value):
            line = f"{key}\t{value}"
            print(line)
            if out_fh:
                out_fh.write(line + "\n")

        total = probe_cpu(row, args.seconds)
        perf, hw_ok, valgrind_ok = probe_tooling(row)
        cv = probe_disk_and_noise(row, args.workdir)

    if total > 1.0:
        warn(f"steal {total:.2f}% during the probe: not a quiet host")
    if cv > 3.0:
        warn(f"CPU loop CV {cv:.1f}%: frequency/thermal noise; expect wide A/B error bars")
    if hw_ok is False:
        warn("no hardware PMU: use Gungraun/Callgrind for deterministic counts")
    if not perf:
        warn("perf missing: no sampling profiler; use the in-process pprof endpoint or install linux-perf")
    if not valgrind_ok:
        warn("valgrind missing: Gungraun/Callgrind/DHAT are unavailable")


if __name__ == "__main__":
    main()
