"""Summarize a paired.py run: python3 test/perf/paired_summary.py PAIRED_DIR

Writes PAIRED_DIR/summary.tsv. Rotating design: compare builds on medians
across interleaved bursts/queries, never on a single pass.
"""

import csv
import sys
from collections import defaultdict
from math import ceil
from pathlib import Path
from statistics import median


def main(root: Path):
    rows = list(csv.reader((root / "paired.tsv").open(), delimiter="\t"))
    writes = defaultdict(list)  # peer, signal -> (items/s, cpu us/item)
    rate_ms = defaultdict(list)  # peer -> ms
    rate_cpu = defaultdict(list)  # peer -> cpu us
    for f in rows:
        if f[0] == "INGEST":
            # size, peer-name, signal, total, seconds, items/s
            writes[f[2], f[3], "items/s"].append(float(f[6]))
        elif f[0] == "CPU_WRITE":
            # peer, signal, round, total, cpu_us
            writes[f[1], f[2], "us/item"].append(int(f[5]) / int(f[4]))
        elif f[0] == "PAIRED_RATE":
            # peer, round, ms, cpu_us
            rate_ms[f[1]].append(float(f[3]))
            rate_cpu[f[1]].append(int(f[4]))
    out = root / "summary.tsv"
    with out.open("w") as fh:
        w = csv.writer(fh, delimiter="\t")
        w.writerow(["build", "metric", "n", "min", "median", "p95", "max"])
        for (peer, signal, kind), data in sorted(writes.items()):
            data.sort()
            w.writerow(
                [
                    peer,
                    f"{kind} {signal}",
                    len(data),
                    *(f"{v:.1f}" for v in (data[0], median(data), data[ceil(0.95 * len(data)) - 1], data[-1])),
                ]
            )
        for peer in sorted(rate_ms):
            for kind, data in sorted((("rate ms", rate_ms[peer]), ("rate cpu us", rate_cpu[peer]))):
                data.sort()
                w.writerow(
                    [
                        peer,
                        kind,
                        len(data),
                        *(f"{v:.1f}" for v in (data[0], median(data), data[ceil(0.95 * len(data)) - 1], data[-1])),
                    ]
                )
    print(out.read_text())


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
