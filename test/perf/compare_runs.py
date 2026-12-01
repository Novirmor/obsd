"""Side-by-side of two modes.py summarize runs (old committed TSV vs new run).

usage: python3 compare_runs.py OLD.tsv NEW.tsv
"""

import csv
import sys

KEEP = [
    ("standalone", "2000", "grouped rate"),
    ("standalone", "200", "grouped rate"),
    ("standalone", "2000", "log count"),
    ("standalone", "2000", "service"),
    ("standalone", "2000", "span tag"),
    ("standalone", "2000", "event tag"),
    ("standalone", "mixed", "all"),
    ("standalone", "peak", "working set"),
    ("standalone", "idle", "working set"),
    ("standalone", "freshness", "log marker"),
    ("standalone", "2000", "metrics"),
    ("standalone", "2000", "logs"),
    ("standalone", "2000", "traces"),
    ("split", "2000", "grouped rate"),
    ("split", "mixed", "all"),
    ("split", "peak", "working set"),
    ("split", "freshness", "log marker"),
    ("split", "2000", "metrics"),
    ("split", "2000", "logs"),
    ("split", "2000", "traces"),
    ("reference", "2000", "grouped rate"),
    ("reference", "mixed", "all"),
    ("reference", "peak", "working set"),
    ("reference", "2000", "metrics"),
    ("reference", "2000", "logs"),
    ("reference", "2000", "traces"),
]


def load(path):
    out = {}
    with open(path, encoding="utf-8") as fh:
        for r in csv.DictReader(fh, delimiter="\t"):
            out[(r["mode"], r["size/phase"], r["measurement"])] = r
    return out


def fmt(r, col):
    if r is None:
        return "—"
    return float(r[col])


old, new = load(sys.argv[1]), load(sys.argv[2])
print(f"{'measurement':38} {'old median':>12} {'new median':>12} {'Δ':>8}   {'old p95/max':>12} {'new p95/max':>12}")
for mode, size, key in KEEP:
    o, n = old.get((mode, size, key)), new.get((mode, size, key))
    if o is None and n is None:
        continue
    tail = "p95" if (o or n) and (o or n)["unit"] == "ms" and size != "freshness" else "max"
    om, nm = fmt(o, "median"), fmt(n, "median")
    delta = f"{(nm / om - 1) * 100:+.0f}%" if isinstance(om, float) and isinstance(nm, float) and om else ""
    print(f"{mode + '/' + size + '/' + key:38} {om:>12} {nm:>12} {delta:>8}   {fmt(o, tail):>12} {fmt(n, tail):>12}")
