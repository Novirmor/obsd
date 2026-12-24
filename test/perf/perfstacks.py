"""Fold `perf script` output into one line per stack and sum it by component.

perf script -i perf.data --no-inline -F comm,tid,period,ip,sym,dso | python3 test/perf/perfstacks.py OUT.folded
"""

from __future__ import annotations

import re
import sys
from collections import Counter
from collections.abc import Iterable, Iterator

FRAME = re.compile(r"\s+[0-9a-f]+ (.*) \(([^()]*(?:\([^()]*\))?[^()]*)\)$")


def simplify(sym: str, dso: str) -> str:
    """Drop C++ arguments and templates, so that one function is one frame."""
    if sym == "[unknown]":
        return "[" + dso.rsplit("/", 1)[-1] + "]"
    sym = re.sub(r"\+0x[0-9a-f]+$", "", sym)
    if "/" in sym or not re.search(r"[<(]", sym) or re.match(r"[\w.]+\.\(\*?\w+\)", sym):
        return sym.replace(";", ",")
    while (short := re.sub(r"<[^<>]*>", "", sym)) != sym:
        sym = short
    return sym.split("(", 1)[0].strip().split(" ")[-1].replace(";", ",") or "[c++]"


def stacks(lines: Iterable[str]) -> Iterator[tuple[list[str], int]]:
    """Yield (frames from the root to the leaf, period)."""
    frames: list[str] = []
    period = 0
    for line in lines:
        if not line.strip():
            if frames:
                yield frames[::-1], period
            frames = []
        elif m := FRAME.match(line):
            frames.append(simplify(m[1], m[2]))
        else:
            numbers = re.findall(r"\d+", line)
            frames, period = [], int(numbers[-1]) if numbers else 1
    if frames:
        yield frames[::-1], period


def main() -> None:
    folded: Counter[str] = Counter()
    for frames, period in stacks(sys.stdin):
        folded[";".join(frames)] += period
    with open(sys.argv[1], "w", encoding="utf-8") as out:
        for stack, n in folded.most_common():
            out.write(f"{stack} {n}\n")


if __name__ == "__main__":
    main()
