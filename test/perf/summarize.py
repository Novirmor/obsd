"""Summarize completed modes.py trials as TSV. Latencies pool raw requests."""

import bisect
import csv
import sys
from collections import defaultdict
from math import ceil
from pathlib import Path
from statistics import median


def schedule(root):
    """(pass, stage) -> position from the run's schedule.tsv, if present."""
    path = root / "schedule.tsv"
    if not path.exists():
        return {}
    with path.open() as f:
        return {(int(r["pass"]), r["stage"]): int(r["position"]) for r in csv.DictReader(f, delimiter="\t")}


def _record_replay_row(values, mode, pass_no, position, fields, phases):
    tag = fields[0]
    if tag == "PHASE":
        phases.append((float(fields[1]), fields[2]))
    elif tag == "INGEST":
        _, size, _, signal, _, _, throughput = fields
        values[mode, size, signal, "units/s"].append(float(throughput))
        where = f"{size} pass {pass_no}" + (f" pos {position}" if position is not None else "")
        values[mode, where, signal, "units/s"].append(float(throughput))
    elif tag == "QUERY":
        _, size, key, ms = fields
        values[mode, size, key, "ms"].append(float(ms))
    elif tag in ("ACK_P95_MS", "ACK_P99_MS"):
        _, size, signal, _, ms = fields
        pct = "p95" if tag == "ACK_P95_MS" else "p99"
        values[mode, size, f"{signal} ack {pct} (per pass)", "ms"].append(float(ms))
    elif tag == "QUIET_ACK_MS":
        values[mode, "quiet", "single-sample ack p95 (per pass)", "ms"].append(float(fields[3]))
    elif tag in ("MIXED", "PACED"):
        _, key, ms = fields
        phase = tag.lower()
        values[mode, phase, key, "ms"].append(float(ms))
        values[mode, phase, "all", "ms"].append(float(ms))
    elif tag == "PACED_INGEST":
        _, _, signal, _, achieved, p95 = fields
        values[mode, "paced", signal + " achieved", "units/s"].append(float(achieved))
        values[mode, "paced", signal + " ack p95 (per pass)", "ms"].append(float(p95))
    elif tag == "VISIBLE_MS":
        values[mode, "freshness", "log marker", "ms"].append(float(fields[1]))
    elif tag == "FLUSH_MS":
        values[mode, fields[1], "explicit flush", "ms"].append(float(fields[2]))


def _summarize_memory(trial, mode, phases, values):
    by_phase = defaultdict(list)
    peak = 0
    peak_components = {}
    app_peak = 0
    with (trial / "memory.csv").open() as f:
        for row in csv.DictReader(f):
            ts = float(row.pop("unix"))
            p = bisect.bisect_right(phases, ts, key=lambda x: x[0]) - 1
            if p < 0 or phases[p][1] == "done":
                continue
            total = sum(map(int, row.values())) / 2**20
            app = sum(int(v) for k, v in row.items() if k in ("standalone", "ingester", "querier")) / 2**20
            by_phase[phases[p][1]].append(total)
            if total > peak:
                peak = total
                peak_components = {k: int(v) / 2**20 for k, v in row.items()}
            app_peak = max(app_peak, app)
    for phase, data in by_phase.items():
        agg = median if phase == "idle" else max
        values[mode, phase, "working set", "MiB"].append(agg(data))
    values[mode, "peak", "working set", "MiB"].append(peak)
    for component, mib in peak_components.items():
        values[mode, "at stack peak", component, "MiB"].append(mib)
    if app_peak:
        values[mode, "peak", "obsd only", "MiB"].append(app_peak)


def summarize(root):
    positions = schedule(root)
    values = defaultdict(list)
    for trial in sorted(root.glob("[0-9]*-*")):
        pass_no, sep, mode = trial.name.partition("-")
        pass_no = int(pass_no)
        position = positions.get((pass_no, mode)) if sep else None
        phases = []
        with (trial / "replay.tsv").open() as replay:
            for fields in csv.reader(replay, delimiter="\t"):
                _record_replay_row(values, mode, pass_no, position, fields, phases)
        if not phases or phases[-1][1] != "done":
            raise ValueError(f"incomplete trial {trial}")
        _summarize_memory(trial, mode, phases, values)
    print("mode\tsize/phase\tmeasurement\tunit\tn\tmin\tmedian\tp95\tmax")
    for key, data in sorted(values.items()):
        data.sort()
        vals = [data[0], median(data), data[ceil(0.95 * len(data)) - 1], data[-1]]
        print(*key, len(data), *(f"{x:.2f}" for x in vals), sep="\t")


if __name__ == "__main__":
    summarize(Path(sys.argv[1]))
