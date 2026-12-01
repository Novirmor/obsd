"""Benchmark and verification report generator: Markdown and Typst/PDF.

Run from the repo root:
  python3 test/perf/report.py RUN_DIR [--profile full|short] [--format md|typ|pdf|all] [--out-dir DIR]
"""

from __future__ import annotations

import argparse
import csv
import datetime
import re
import subprocess as sp
import sys
import tempfile
from pathlib import Path

DEFAULT_MODES = [("reference", "Native"), ("standalone", "Standalone"), ("split", "Split")]
MODE_COLORS = {
    "reference": "#64748b",
    "standalone": "#0d9488",
    "split": "#4f46e5",
}
EXTRA_COLORS = ["#d97706", "#0284c7", "#9333ea"]

INGEST = [("metrics", "Metrics (samples/s)"), ("logs", "Logs (lines/s)"), ("traces", "Traces (spans/s)")]
ACKS = [
    ("metrics ack p95 (per pass)", "Metrics"),
    ("logs ack p95 (per pass)", "Logs"),
    ("traces ack p95 (per pass)", "Traces"),
]
QUERIES = [
    ("grouped rate", "PromQL sum by (group) (rate(...[5m]))"),
    ("log count", "LogQL sum(count_over_time(...[10m]))"),
    ("service", "Traces: search by service"),
    ("span tag", "Traces: search by span tag"),
    ("event tag", "Traces: search by event tag"),
]
MIXED = [
    ("all", "All panels"),
    ("grouped rate", "PromQL grouped rate"),
    ("log count", "LogQL log count"),
    ("service", "Trace search by service"),
    ("span tag", "Trace search by span tag"),
    ("event tag", "Trace search by event tag"),
]
PHASES = [
    ("idle", "Idle"),
    ("write-200", "Writing, small corpus"),
    ("query-200", "Querying, small corpus"),
    ("write-2000", "Writing, large corpus"),
    ("query-2000", "Querying, large corpus"),
    ("peak", "Peak"),
]

_BENCH_RE = re.compile(
    r"^(Benchmark\S+)\s+\d+\s+([\d.]+)\s+ns/op"
    r"(?:.*?([\d.]+)\s+B/op)?"
    r"(?:.*?([\d.]+)\s+allocs/op)?"
)


# A modes.py matrix compares setups (native, standalone, split) on one
# build. It backs claims about obsd against the native stack; a claim that
# one build beats another needs task perf:ab instead.
SCOREBOARD_NOTE = (
    "Scoreboard: setups compared on one build, with the obsd results cache on "
    "(the native stack has none). Use it for obsd against the native stack and "
    "standalone against split; a change between two builds needs task perf:ab."
)


def load_summary(path: Path) -> dict[tuple[str, str, str], tuple[float | None, float | None, int]]:
    with path.open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh, delimiter="\t"))
    out: dict[tuple[str, str, str], tuple[float | None, float | None, int]] = {}
    for r in rows:

        def num(k: str, _r: dict[str, str] = r) -> float | None:
            v = _r.get(k)
            return float(v) if v not in (None, "", "-") else None

        out[(r["mode"], r["size/phase"], r["measurement"])] = (num("median"), num("p95"), int(r["n"]))
    return out


def load_results(path: Path) -> list[tuple[str, str, str]]:
    if not path.exists():
        return []
    out: list[tuple[str, str, str]] = []
    with path.open(encoding="utf-8") as fh:
        reader = csv.DictReader(fh, delimiter="\t")
        for r in reader:
            out.append((r["suite"], r["status"], r["duration_s"]))
    return out


def load_micro(path: Path) -> list[tuple[str, str, str, str]]:
    if not path.exists():
        return []
    out: list[tuple[str, str, str, str]] = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            m = _BENCH_RE.match(line.strip())
            if m:
                name, ns, b_op, allocs = m.groups()
                out.append((name, ns, b_op or "—", allocs or "—"))
    return out


def load_hostprobe(path: Path) -> str | None:
    if not path.exists():
        return None
    kv: dict[str, str] = {}
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            parts = line.rstrip("\n").split("\t", 1)
            if len(parts) == 2:
                kv[parts[0]] = parts[1]
    bits: list[str] = []
    if kv.get("cpu.model"):
        cpus = f" ({kv['host.cpus']} vCPU)" if kv.get("host.cpus") else ""
        bits.append(f"{kv['cpu.model']}{cpus}")
    if kv.get("host.kernel"):
        bits.append(f"Linux {kv['host.kernel']}")
    return ", ".join(bits) if bits else None


def detect_version() -> str:
    try:
        return sp.check_output(["git", "describe", "--always", "--dirty"], text=True, stderr=sp.DEVNULL).strip()
    except (OSError, sp.CalledProcessError):
        for candidate in (Path(".version"), Path(__file__).resolve().parents[2] / ".version"):
            if candidate.is_file():
                text = candidate.read_text(encoding="utf-8").strip()
                if text:
                    return text
        return "unknown"


def fmt(v: float | None, unit: str) -> str:
    if v is None:
        return "—"
    if unit == "rate":
        return f"{v / 1e6:.2f} M" if v >= 1e6 else f"{v / 1e3:.0f} k"
    if unit == "MiB":
        return f"{v:.0f} MiB"
    if v >= 1000:
        return f"{v / 1000:.2f} s"
    return f"{v:.1f} ms" if v < 10 else f"{v:.0f} ms"


def versus_ratio(v: float | None, ref: float | None, higher_better: bool) -> float | None:
    if v is None or ref is None or v == 0 or ref == 0:
        return None
    return (v / ref) if higher_better else (ref / v)


def versus_text(v: float | None, ref: float | None, higher_better: bool) -> tuple[str, str]:
    """Return (display text, kind) where kind is 'neutral' | 'better' | 'worse'."""
    r = versus_ratio(v, ref, higher_better)
    if r is None:
        return "—", "neutral"
    if 0.95 <= r <= 1.05:
        return "≈ parity", "neutral"
    if r > 1:
        label = f"{r:.1f}× better" if r >= 1.95 else f"{r:.2f}× better"
        return label, "better"
    inv = 1 / r
    label = f"{inv:.1f}× worse" if inv >= 1.95 else f"{inv:.2f}× worse"
    return label, "worse"


def mode_color(mode: str, idx: int) -> str:
    if mode in MODE_COLORS:
        return MODE_COLORS[mode]
    return EXTRA_COLORS[idx % len(EXTRA_COLORS)]


def extract_highlights(
    d: dict[tuple[str, str, str], tuple[float | None, float | None, int]],
    modes: list[tuple[str, str]],
) -> list[tuple[str, str, str, str]]:
    """Return up to 4 KPI cards: (label, value_str, delta_str, kind)."""
    primary_mode = "standalone" if any(m == "standalone" for m, _ in modes) else modes[0][0]
    primary_name = dict(modes).get(primary_mode, primary_mode)
    candidates: list[tuple[tuple[str, str], str, str, bool, bool]] = [
        (("peak", "working set"), f"{primary_name} peak memory", "MiB", False, False),
        (("2000", "log count"), f"{primary_name} LogQL (large)", "ms", False, False),
        (("2000", "service"), f"{primary_name} trace search", "ms", False, False),
        (("2000", "logs"), f"{primary_name} log ingest", "rate", True, False),
        (("2000", "grouped rate"), f"{primary_name} PromQL (large)", "ms", False, False),
        (("mixed", "all"), f"{primary_name} mixed p95", "ms", False, True),
    ]
    kpis: list[tuple[str, str, str, str]] = []
    for key, label, unit, higher_better, p95 in candidates:
        got = d.get((primary_mode, *key))
        if got is None:
            continue
        val = got[1] if p95 else got[0]
        if val is None:
            continue
        ref_got = d.get(("reference", *key))
        ref_val = None if ref_got is None else (ref_got[1] if p95 else ref_got[0])
        delta_txt, kind = versus_text(val, ref_val, higher_better)
        delta = f"{delta_txt} vs Native" if delta_txt != "—" else "no native baseline"
        kpis.append((label, fmt(val, unit), delta, kind))
        if len(kpis) == 4:
            break
    return kpis


def build_table_rows(
    d: dict[tuple[str, str, str], tuple[float | None, float | None, int]],
    modes: list[tuple[str, str]],
    rows: list[tuple[tuple[str, str], str]],
    unit: str,
    higher_better: bool,
    p95: bool = False,
) -> list[tuple[str, list[tuple[str, bool]], list[tuple[str, str]]]]:
    """Build structured rows: (label, [(formatted_val, is_best)], [(vs_text, kind)])."""
    others = [(m, name) for m, name in modes if m != "reference"]
    result: list[tuple[str, list[tuple[str, bool]], list[tuple[str, str]]]] = []
    for key, label in rows:
        vals: dict[str, float | None] = {}
        for mode, _ in modes:
            got = d.get((mode, *key))
            vals[mode] = None if got is None else (got[1] if p95 else got[0])
        present = [v for v in vals.values() if v is not None]
        if not present:
            continue
        best = (max if higher_better else min)(present)
        val_cells = [(fmt(vals[m], unit), vals[m] == best and len(present) > 1) for m, _ in modes]
        ref = vals.get("reference")
        vs_cells = [versus_text(vals[m], ref, higher_better) for m, _ in others]
        result.append((label, val_cells, vs_cells))
    return result


def build_summary_rows(
    d: dict[tuple[str, str, str], tuple[float | None, float | None, int]],
    modes: list[tuple[str, str]],
) -> list[tuple[str, list[tuple[str, bool]], list[tuple[str, str]]]]:
    specs: list[tuple[tuple[str, str], str, str, bool, bool]] = [
        (("2000", "metrics"), "Large ingest: metrics (samples/s)", "rate", True, False),
        (("2000", "logs"), "Large ingest: logs (lines/s)", "rate", True, False),
        (("2000", "traces"), "Large ingest: traces (spans/s)", "rate", True, False),
        (("2000", "grouped rate"), "Large query: PromQL grouped rate", "ms", False, False),
        (("2000", "log count"), "Large query: LogQL log count", "ms", False, False),
        (("2000", "service"), "Large query: trace search by service", "ms", False, False),
        (("mixed", "all"), "Mixed dashboard p95 (all panels)", "ms", False, True),
        (("freshness", "log marker"), "Freshness (write to query)", "ms", False, False),
        (("peak", "working set"), "Peak working set", "MiB", False, False),
    ]
    out: list[tuple[str, list[tuple[str, bool]], list[tuple[str, str]]]] = []
    for key, label, unit, higher_better, p95 in specs:
        out.extend(build_table_rows(d, modes, [(key, label)], unit, higher_better, p95=p95))
    return out


def md_vs_cell(txt: str, kind: str) -> str:
    if kind == "better":
        return f"**▲ {txt}**"
    if kind == "worse":
        return f"▼ {txt}"
    if txt == "≈ parity":
        return "≈ parity"
    return txt


def md_table(
    title: str,
    header: str,
    modes: list[tuple[str, str]],
    rows: list[tuple[str, list[tuple[str, bool]], list[tuple[str, str]]]],
    level: int = 3,
) -> list[str]:
    if not rows:
        return []
    others = [(m, name) for m, name in modes if m != "reference"]
    cols = [header] + [name for _, name in modes] + [f"{name} vs native" for _, name in others]
    lines = [f"{'#' * level} {title}", ""]
    lines.append("| " + " | ".join(cols) + " |")
    lines.append("|" + "|".join([":---"] + ["---:"] * len(modes) + [":---:"] * len(others)) + "|")
    for label, val_cells, vs_cells in rows:
        vals_fmt = [f"**{s}**" if is_best else s for s, is_best in val_cells]
        vs_fmt = [md_vs_cell(txt, kind) for txt, kind in vs_cells]
        lines.append(f"| {label} | " + " | ".join(vals_fmt + vs_fmt) + " |")
    return lines + [""]


def render_markdown(
    d: dict[tuple[str, str, str], tuple[float | None, float | None, int]],
    modes: list[tuple[str, str]],
    title: str,
    notes: list[str],
    date_str: str,
    version_str: str,
    host_str: str | None,
    profile: str = "full",
) -> str:
    trials = max((n for (_, _, meas), (_, _, n) in d.items() if meas == "explicit flush"), default=0)
    out = [f"# {title}", ""]
    out += [
        "| Metadata | Value |",
        "|:---|:---|",
        f"| Date | {date_str} |",
        f"| Version | `{version_str}` |",
        f"| Profile | `{profile}` |",
        f"| Trials | {trials or 2} per setup (rotated order) |",
        "| Container limits | 2 CPU, 512 MiB |",
    ]
    if host_str:
        out.append(f"| Host | {host_str} |")
    out.append("")

    kpis = extract_highlights(d, modes)
    if kpis:
        out += ["## Highlights", ""]
        for label, val_str, delta, _ in kpis:
            out.append(f"- **{label}:** **{val_str}** ({delta})")
        out.append("")

    out += [
        "**Setups compared:** Native (Prometheus, Loki, Jaeger) · Standalone (single obsd process, local volume) · "
        "Split (obsd ingester + querier, Postgres + S3). **Bold** marks the best value in a row.",
        "",
    ]
    for n in notes:
        out += [f"> {n}", ""]

    out += md_table("1. Executive summary", "Metric", modes, build_summary_rows(d, modes), level=2)

    if profile == "short":
        out += ["## 2. Freshness", ""]
        out += md_table(
            "From write to visible in a query",
            "Probe",
            modes,
            build_table_rows(d, modes, [(("freshness", "log marker"), "Log line")], "ms", False),
        )
        out += ["## 3. Memory (peak working set)", ""]
        out += md_table(
            "Peak working set",
            "Phase",
            modes,
            build_table_rows(d, modes, [(("peak", "working set"), "Peak")], "MiB", False),
        )
        return "\n".join(out).rstrip() + "\n"

    out += ["## 2. Ingest", ""]
    for size, corpus in [("200", "small corpus (200 series)"), ("2000", "large corpus (2,000 series)")]:
        rows = build_table_rows(d, modes, [((size, k), label) for k, label in INGEST], "rate", True)
        out += md_table(f"Throughput, {corpus}", "Signal", modes, rows)
    for size, corpus in [("200", "small corpus"), ("2000", "large corpus")]:
        rows = build_table_rows(d, modes, [((size, k), label) for k, label in ACKS], "ms", False)
        out += md_table(f"ACK latency p95, {corpus}", "Signal", modes, rows)

    out += ["## 3. Queries on a quiet stack (after ingest)", ""]
    for size, corpus in [("2000", "large corpus"), ("200", "small corpus")]:
        rows_med = build_table_rows(d, modes, [((size, k), label) for k, label in QUERIES], "ms", False)
        out += md_table(f"Median latency, {corpus}", "Query", modes, rows_med)
        rows_p95 = build_table_rows(d, modes, [((size, k), label) for k, label in QUERIES], "ms", False, p95=True)
        out += md_table(f"p95 latency, {corpus}", "Query", modes, rows_p95)

    out += [
        "## 4. Mixed dashboard during maximum-rate ingest",
        "",
        "The dashboard reads the committed small corpus every 200 ms while the large corpus is written as "
        "fast as each setup accepts it. A faster ingest therefore also means more competing work.",
        "",
    ]
    out += md_table(
        "Median latency",
        "Panel",
        modes,
        build_table_rows(d, modes, [(("mixed", k), label) for k, label in MIXED], "ms", False),
    )
    out += md_table(
        "p95 latency",
        "Panel",
        modes,
        build_table_rows(d, modes, [(("mixed", k), label) for k, label in MIXED], "ms", False, p95=True),
    )

    sec_num = 5
    if any(k[1] == "paced" for k in d):
        out += [
            f"## {sec_num}. Dashboard under identical paced ingest",
            "",
            "Metrics at 100k samples/s and logs at 5k lines/s, at the same time and the same rate for every "
            "setup, open loop. The dashboard reads the committed small corpus every 200 ms. Unlike the "
            "phase above, a faster ingest does not add load here.",
            "",
        ]
        out += md_table(
            "Median latency",
            "Panel",
            modes,
            build_table_rows(d, modes, [(("paced", k), label) for k, label in MIXED], "ms", False),
        )
        out += md_table(
            "p95 latency",
            "Panel",
            modes,
            build_table_rows(d, modes, [(("paced", k), label) for k, label in MIXED], "ms", False, p95=True),
        )
        out += md_table(
            "Ingest kept up (target: 100k samples/s, 5k lines/s)",
            "Signal",
            modes,
            build_table_rows(
                d,
                modes,
                [
                    (("paced", "metrics achieved"), "Metrics (samples/s)"),
                    (("paced", "logs achieved"), "Logs (lines/s)"),
                ],
                "rate",
                True,
            ),
        )
        out += md_table(
            "ACK p95 under paced load",
            "Signal",
            modes,
            build_table_rows(
                d,
                modes,
                [(("paced", "metrics ack p95 (per pass)"), "Metrics"), (("paced", "logs ack p95 (per pass)"), "Logs")],
                "ms",
                False,
            ),
        )
        sec_num += 1

    out += [f"## {sec_num}. Freshness", ""]
    out += md_table(
        "From write to visible in a query",
        "Probe",
        modes,
        build_table_rows(d, modes, [(("freshness", "log marker"), "Log line")], "ms", False),
    )
    sec_num += 1

    out += [f"## {sec_num}. Memory (whole stack, working set)", ""]
    out += md_table(
        "Median working set",
        "Phase",
        modes,
        build_table_rows(d, modes, [((p, "working set"), label) for p, label in PHASES], "MiB", False),
    )
    return "\n".join(out).rstrip() + "\n"


def render_dev_markdown(
    results: list[tuple[str, str, str]],
    micro: list[tuple[str, str, str, str]],
    title: str,
    notes: list[str],
    date_str: str,
    version_str: str,
    host_str: str | None,
) -> str:
    passed = sum(1 for _, st, _ in results if st == "PASS")
    total = len(results)
    total_s = sum(int(dur) for _, _, dur in results if dur.isdigit())
    overall = "PASS" if total > 0 and passed == total else ("FAIL" if total > 0 else "OK")
    out = [f"# {title}", ""]
    out += [
        "| Metadata | Value |",
        "|:---|:---|",
        f"| Date | {date_str} |",
        f"| Version | `{version_str}` |",
        "| Level | `L4 (dev)` |",
        f"| Summary | **{overall}** ({passed}/{total} suites, {total_s} s) |",
    ]
    if host_str:
        out.append(f"| Host | {host_str} |")
    out.append("")
    for n in notes:
        out += [f"> {n}", ""]

    if results:
        out += [
            "## 1. Suite results",
            "",
            "| Suite | Status | Duration (s) |",
            "|:---|:---:|---:|",
        ]
        for suite, status, dur in results:
            out.append(f"| {suite} | **{status}** | {dur} |")
        out.append("")

    if micro:
        sec = 2 if results else 1
        out += [
            f"## {sec}. Microbenchmarks",
            "",
            "| Benchmark | ns/op | B/op | allocs/op |",
            "|:---|---:|---:|---:|",
        ]
        for name, ns, b_op, allocs in micro:
            out.append(f"| `{name}` | {ns} | {b_op} | {allocs} |")
        out.append("")

    return "\n".join(out).rstrip() + "\n"


def typ_escape(s: str) -> str:
    for ch in ("\\", "#", "*", "_", "`", "$", "<", ">", "@", "[", "]"):
        s = s.replace(ch, "\\" + ch)
    return s


def typ_preamble(
    kicker: str,
    title: str,
    subtitle: str,
    meta_items: list[tuple[str, str]],
    date_str: str,
    version_str: str,
    host_str: str | None,
    notes: list[str],
) -> list[str]:
    lines: list[str] = [
        f'#set document(title: "{typ_escape(title)}")',
        '#set page(paper: "a4", margin: (x: 15mm, y: 17mm),',
        "  header: context { if counter(page).get().first() > 1 [",
        '    #set text(size: 7.5pt, fill: rgb("#64748b"))',
        f"    #grid(columns: (1fr, auto), [*{typ_escape(title)}*], [`{typ_escape(version_str)}`])",
        '    #v(2pt)#line(length: 100%, stroke: 0.4pt + rgb("#e2e8f0"))',
        "  ] },",
        "  footer: context [",
        '    #line(length: 100%, stroke: 0.4pt + rgb("#e2e8f0"))#v(3pt)',
        '    #set text(size: 7.5pt, fill: rgb("#64748b"))',
        f'    #grid(columns: (1fr, auto), [obsd · {typ_escape(date_str)}], [Page #counter(page).display("1 / 1", both: true)])',
        "  ],",
        ")",
        '#set text(font: ("Liberation Sans", "DejaVu Sans"), size: 9pt, fill: rgb("#1e293b"), number-width: "tabular")',
        "#set par(leading: 0.58em)",
        "#show heading: set block(sticky: true, above: 1.1em, below: 0.45em)",
        '#show heading.where(level: 3): set text(size: 10pt, weight: "bold", fill: rgb("#334155"))',
        "#set table(",
        "  inset: (x: 6pt, y: 4.5pt),",
        '  stroke: (x: none, y: 0.4pt + rgb("#e2e8f0")),',
        '  fill: (x, y) => if y == 0 { rgb("#f1f5f9") } else if calc.odd(y) { white } else { rgb("#f8fafc") },',
        ")",
        "",
        '#block(width: 100%, fill: rgb("#0f172a"), radius: 5pt, inset: (x: 14pt, y: 12pt), stroke: (left: 4pt + rgb("#14b8a6")))[',
        f'  #text(size: 7.5pt, weight: "bold", fill: rgb("#5eead4"), tracking: 0.8pt)[{typ_escape(kicker)}]',
        "  #v(2pt)",
        f'  #text(size: 16pt, weight: "bold", fill: white)[{typ_escape(title)}]',
        "  #v(2pt)",
        f'  #text(size: 8.5pt, fill: rgb("#cbd5e1"))[{typ_escape(subtitle)}]',
        "]",
        "#v(6pt)",
        f"#grid(columns: ({', '.join(['1fr'] * len(meta_items))}), gutter: 6pt,",
    ]
    for label, val in meta_items:
        lines.append(
            '  block(width: 100%, fill: rgb("#f8fafc"), stroke: 0.5pt + rgb("#e2e8f0"), radius: 3pt, inset: (x: 8pt, y: 6pt))['
            f'#text(size: 7pt, weight: "bold", fill: rgb("#64748b"))[{typ_escape(label.upper())}]#linebreak()'
            f'#text(size: 8.5pt, weight: "bold", fill: rgb("#0f172a"))[{typ_escape(val)}]'
            "],"
        )
    lines.append(")")
    if host_str:
        lines += [
            "#v(4pt)",
            '#block(width: 100%, fill: rgb("#f8fafc"), stroke: 0.5pt + rgb("#e2e8f0"), radius: 3pt, inset: (x: 8pt, y: 5pt))['
            f'#text(size: 7.5pt, fill: rgb("#475569"))[*Host:* {typ_escape(host_str)}]'
            "]",
        ]
    lines.append("#v(8pt)")
    for n in notes:
        lines.append(
            f'#block(width: 100%, inset: 8pt, radius: 3pt, fill: rgb("#fefce8"), stroke: (left: 2.5pt + rgb("#ca8a04")))[#text(size: 8.5pt)[{typ_escape(n)}]]'
        )
        lines.append("#v(4pt)")
    return lines


def typ_section_heading(num: str, title: str) -> list[str]:
    return [
        f'#block(breakable: false, sticky: true)[#v(4pt)#text(size: 11.5pt, weight: "bold", fill: rgb("#0d9488"))[{typ_escape(num)}] #h(4pt) #text(size: 12pt, weight: "bold", fill: rgb("#0f172a"))[{typ_escape(title)}]#v(2pt)#line(length: 100%, stroke: 0.7pt + rgb("#cbd5e1"))]',
        "#v(4pt)",
    ]


def typ_kpi_cards(cards: list[tuple[str, str, str, str]]) -> list[str]:
    if not cards:
        return []
    palette = {
        "better": ("#0d9488", "#0f766e"),
        "worse": ("#e11d48", "#b91c1c"),
        "neutral": ("#64748b", "#475569"),
    }
    lines = [f"#grid(columns: ({', '.join(['1fr'] * len(cards))}), gutter: 6pt,"]
    for label, val, sub, kind in cards:
        top_c, sub_c = palette.get(kind, palette["neutral"])
        lines.append(
            f'  block(width: 100%, fill: white, stroke: (top: 2.5pt + rgb("{top_c}"), rest: 0.5pt + rgb("#e2e8f0")), radius: 3pt, inset: (x: 8pt, y: 7pt))['
            f'#text(size: 7pt, weight: "bold", fill: rgb("#64748b"))[{typ_escape(label.upper())}]#v(2pt)'
            f'#text(size: 14pt, weight: "bold", fill: rgb("#0f172a"))[{typ_escape(val)}]#v(1pt)'
            f'#text(size: 7.5pt, weight: "bold", fill: rgb("{sub_c}"))[{typ_escape(sub)}]'
            "],"
        )
    lines += [")", "#v(10pt)"]
    return lines


def typ_bar_chart_card(
    title: str,
    subtitle: str,
    d: dict[tuple[str, str, str], tuple[float | None, float | None, int]],
    modes: list[tuple[str, str]],
    items: list[tuple[tuple[str, str], str]],
    unit: str,
) -> list[str]:
    groups: list[tuple[str, list[tuple[str, str, float, str]]]] = []
    for key, label in items:
        entries: list[tuple[str, str, float, str]] = []
        for idx, (mode, mname) in enumerate(modes):
            got = d.get((mode, *key))
            if got is not None and got[0] is not None:
                entries.append((mname, mode_color(mode, idx), got[0], fmt(got[0], unit)))
        if entries:
            groups.append((label, entries))
    if not groups:
        return []

    lines = [
        '#block(breakable: false, width: 100%, fill: rgb("#f8fafc"), stroke: 0.5pt + rgb("#e2e8f0"), radius: 4pt, inset: 9pt)[',
        f'  #text(size: 9.5pt, weight: "bold", fill: rgb("#0f172a"))[{typ_escape(title)}]',
        f'  #h(6pt)#text(size: 7.5pt, fill: rgb("#64748b"))[{typ_escape(subtitle)}]',
        "  #v(5pt)",
    ]
    for label, entries in groups:
        max_v = max(v for _, _, v, _ in entries) or 1.0
        lines.append(f'  #text(size: 8pt, weight: "bold", fill: rgb("#334155"))[{typ_escape(label)}]')
        lines.append("  #v(2pt)")
        lines.append(
            "  #grid(columns: (58pt, 1fr, 52pt), row-gutter: 3pt, column-gutter: 6pt, align: (left, left, right),"
        )
        for mname, color, val, val_str in entries:
            pct = max(2.0, min(100.0, (val / max_v) * 100.0))
            lines.append(
                f'    text(size: 7.5pt, fill: rgb("#475569"))[{typ_escape(mname)}], '
                f'box(width: {pct:.1f}%, height: 6.5pt, radius: 2pt, fill: rgb("{color}")), '
                f'text(size: 7.5pt, weight: "bold", fill: rgb("#0f172a"))[{typ_escape(val_str)}],'
            )
        lines.append("  )")
        lines.append("  #v(4pt)")
    lines += ["]", "#v(6pt)"]
    return lines


def typ_visual_comparison(
    d: dict[tuple[str, str, str], tuple[float | None, float | None, int]],
    modes: list[tuple[str, str]],
    sec_num: str,
) -> list[str]:
    legend_parts = []
    for idx, (mode, name) in enumerate(modes):
        c = mode_color(mode, idx)
        legend_parts.append(
            f'#box(width: 7pt, height: 7pt, radius: 1.5pt, fill: rgb("{c}")) #h(2pt) #text(size: 8pt, weight: "bold")[{typ_escape(name)}]'
        )
    lines = typ_section_heading(sec_num, "Visual comparison")
    lines.insert(0, "#pagebreak(weak: true)")
    lines.append("#block[" + " #h(10pt) ".join(legend_parts) + "]#v(5pt)")
    lines += typ_bar_chart_card(
        "Large-corpus ingest throughput",
        "higher is better",
        d,
        modes,
        [(("2000", "metrics"), "Metrics"), (("2000", "logs"), "Logs"), (("2000", "traces"), "Traces")],
        "rate",
    )
    lines += typ_bar_chart_card(
        "Large-corpus query latency (median)",
        "lower is better",
        d,
        modes,
        [(("2000", "grouped rate"), "PromQL"), (("2000", "log count"), "LogQL"), (("2000", "service"), "Trace search")],
        "ms",
    )
    lines += typ_bar_chart_card(
        "Memory working set across phases",
        "lower is better",
        d,
        modes,
        [
            (("idle", "working set"), "Idle"),
            (("write-2000", "working set"), "Write 2000"),
            (("peak", "working set"), "Peak"),
        ],
        "MiB",
    )
    return lines


def typ_pill(txt: str, kind: str) -> str:
    esc = typ_escape(txt)
    if kind == "better":
        return f'#box(fill: rgb("#ccfbf1"), inset: (x: 5pt, y: 2pt), radius: 3pt)[#text(size: 7.5pt, fill: rgb("#0f766e"), weight: "bold")[{esc}]]'
    if kind == "worse":
        return f'#box(fill: rgb("#fee2e2"), inset: (x: 5pt, y: 2pt), radius: 3pt)[#text(size: 7.5pt, fill: rgb("#b91c1c"), weight: "bold")[{esc}]]'
    return f'#box(fill: rgb("#f1f5f9"), inset: (x: 5pt, y: 2pt), radius: 3pt)[#text(size: 7.5pt, fill: rgb("#475569"))[{esc}]]'


def typ_table(
    title: str,
    header: str,
    modes: list[tuple[str, str]],
    rows: list[tuple[str, list[tuple[str, bool]], list[tuple[str, str]]]],
    show_title: bool = True,
) -> list[str]:
    if not rows:
        return []
    others = [(m, name) for m, name in modes if m != "reference"]
    ncols = 1 + len(modes) + len(others)
    cols_spec = ", ".join(["1.8fr"] + ["0.95fr"] * len(modes) + ["1.1fr"] * len(others))
    aligns = ", ".join(["left"] + ["right"] * len(modes) + ["center"] * len(others))
    headers = [header] + [name for _, name in modes] + [f"{name} vs native" for _, name in others]
    lines: list[str] = []
    if show_title:
        lines += [f"=== {typ_escape(title)}", ""]
    lines.append("#block(breakable: false)[")
    lines.append(f"  #table(columns: ({cols_spec}), align: ({aligns}),")
    lines.append("    table.header(" + ", ".join(f"[*{typ_escape(h)}*]" for h in headers) + "),")
    for label, val_cells, vs_cells in rows:
        cells = [f"[{typ_escape(label)}]"]
        for s, is_best in val_cells:
            esc = typ_escape(s)
            cells.append(f"[*{esc}*]" if is_best else f"[{esc}]")
        for txt, kind in vs_cells:
            cells.append(f"[{typ_pill(txt, kind)}]")
        if len(cells) != ncols:
            raise ValueError("column count mismatch")
        lines.append("    " + ", ".join(cells) + ",")
    lines += ["  )", "]", ""]
    return lines


def render_typst(
    d: dict[tuple[str, str, str], tuple[float | None, float | None, int]],
    modes: list[tuple[str, str]],
    title: str,
    notes: list[str],
    date_str: str,
    version_str: str,
    host_str: str | None,
    profile: str = "full",
) -> str:
    trials = max((n for (_, _, meas), (_, _, n) in d.items() if meas == "explicit flush"), default=0)
    meta_items = [
        ("Date", date_str),
        ("Version", version_str),
        ("Profile", profile),
        ("Trials / Limits", f"{trials or 2} rotated · 2C / 512 MiB"),
    ]
    lines = typ_preamble(
        "OBSD BENCHMARK REPORT",
        title,
        "Scoreboard across Native (Prometheus, Loki, Jaeger), Standalone, and Split setups.",
        meta_items,
        date_str,
        version_str,
        host_str,
        notes,
    )

    lines += typ_kpi_cards(extract_highlights(d, modes))
    lines += typ_section_heading("01", "Executive summary")
    lines += typ_table("Executive summary", "Metric", modes, build_summary_rows(d, modes), show_title=False)
    lines += typ_visual_comparison(d, modes, "02")

    if profile == "short":
        lines += typ_section_heading("03", "Freshness & peak memory")
        lines += typ_table(
            "From write to visible in a query",
            "Probe",
            modes,
            build_table_rows(d, modes, [(("freshness", "log marker"), "Log line")], "ms", False),
        )
        lines += typ_table(
            "Peak working set",
            "Phase",
            modes,
            build_table_rows(d, modes, [(("peak", "working set"), "Peak")], "MiB", False),
        )
        return "\n".join(lines).rstrip() + "\n"

    lines += typ_section_heading("03", "Ingest")
    for size, corpus in [("200", "small corpus (200 series)"), ("2000", "large corpus (2,000 series)")]:
        rows = build_table_rows(d, modes, [((size, k), label) for k, label in INGEST], "rate", True)
        lines += typ_table(f"Throughput, {corpus}", "Signal", modes, rows)
    for size, corpus in [("200", "small corpus"), ("2000", "large corpus")]:
        rows = build_table_rows(d, modes, [((size, k), label) for k, label in ACKS], "ms", False)
        lines += typ_table(f"ACK latency p95, {corpus}", "Signal", modes, rows)

    lines += typ_section_heading("04", "Queries on a quiet stack (after ingest)")
    for size, corpus in [("2000", "large corpus"), ("200", "small corpus")]:
        rows_med = build_table_rows(d, modes, [((size, k), label) for k, label in QUERIES], "ms", False)
        lines += typ_table(f"Median latency, {corpus}", "Query", modes, rows_med)
        rows_p95 = build_table_rows(d, modes, [((size, k), label) for k, label in QUERIES], "ms", False, p95=True)
        lines += typ_table(f"p95 latency, {corpus}", "Query", modes, rows_p95)

    lines += typ_section_heading("05", "Mixed dashboard during maximum-rate ingest")
    lines += [
        "The dashboard reads the committed small corpus every 200 ms while the large corpus is written as "
        "fast as each setup accepts it. A faster ingest therefore also means more competing work.",
        "",
    ]
    lines += typ_table(
        "Median latency",
        "Panel",
        modes,
        build_table_rows(d, modes, [(("mixed", k), label) for k, label in MIXED], "ms", False),
    )
    lines += typ_table(
        "p95 latency",
        "Panel",
        modes,
        build_table_rows(d, modes, [(("mixed", k), label) for k, label in MIXED], "ms", False, p95=True),
    )

    sec = 6
    if any(k[1] == "paced" for k in d):
        lines += typ_section_heading(f"{sec:02d}", "Dashboard under identical paced ingest")
        lines += [
            "Metrics at 100k samples/s and logs at 5k lines/s, at the same time and the same rate for every "
            "setup, open loop. The dashboard reads the committed small corpus every 200 ms.",
            "",
        ]
        lines += typ_table(
            "Median latency",
            "Panel",
            modes,
            build_table_rows(d, modes, [(("paced", k), label) for k, label in MIXED], "ms", False),
        )
        lines += typ_table(
            "p95 latency",
            "Panel",
            modes,
            build_table_rows(d, modes, [(("paced", k), label) for k, label in MIXED], "ms", False, p95=True),
        )
        lines += typ_table(
            "Ingest kept up (target: 100k samples/s, 5k lines/s)",
            "Signal",
            modes,
            build_table_rows(
                d,
                modes,
                [
                    (("paced", "metrics achieved"), "Metrics (samples/s)"),
                    (("paced", "logs achieved"), "Logs (lines/s)"),
                ],
                "rate",
                True,
            ),
        )
        lines += typ_table(
            "ACK p95 under paced load",
            "Signal",
            modes,
            build_table_rows(
                d,
                modes,
                [(("paced", "metrics ack p95 (per pass)"), "Metrics"), (("paced", "logs ack p95 (per pass)"), "Logs")],
                "ms",
                False,
            ),
        )
        sec += 1

    lines += typ_section_heading(f"{sec:02d}", "Freshness")
    lines += typ_table(
        "From write to visible in a query",
        "Probe",
        modes,
        build_table_rows(d, modes, [(("freshness", "log marker"), "Log line")], "ms", False),
    )
    sec += 1

    lines += typ_section_heading(f"{sec:02d}", "Memory (whole stack, working set)")
    lines += typ_table(
        "Median working set",
        "Phase",
        modes,
        build_table_rows(d, modes, [((p, "working set"), label) for p, label in PHASES], "MiB", False),
    )
    return "\n".join(lines).rstrip() + "\n"


def render_dev_typst(
    results: list[tuple[str, str, str]],
    micro: list[tuple[str, str, str, str]],
    title: str,
    notes: list[str],
    date_str: str,
    version_str: str,
    host_str: str | None,
) -> str:
    passed = sum(1 for _, st, _ in results if st == "PASS")
    total = len(results)
    total_s = sum(int(dur) for _, _, dur in results if dur.isdigit())
    overall = "PASS" if total > 0 and passed == total else ("FAIL" if total > 0 else "OK")
    overall_kind = "better" if overall in ("PASS", "OK") else "worse"

    meta_items = [
        ("Date", date_str),
        ("Version", version_str),
        ("Level", "L4 (dev / Docker)"),
        ("Outcome", f"{overall} ({passed}/{total} suites)"),
    ]
    lines = typ_preamble(
        "OBSD L4 VERIFICATION REPORT",
        title,
        "Local developer verification: integration, Docker E2E, PromQL compliance, and microbenchmarks.",
        meta_items,
        date_str,
        version_str,
        host_str,
        notes,
    )

    kpis = [
        ("Overall status", overall, f"{passed} of {total} suites passed", overall_kind),
        ("Total duration", f"{total_s} s", "across recorded suites", "neutral"),
        ("Microbenchmarks", str(len(micro)), "hot-path benchmarks", "neutral"),
        ("PromQL target", "661 / 661", "official compliance suite", "neutral"),
    ]
    lines += typ_kpi_cards(kpis)

    if results:
        lines += typ_section_heading("01", "Suite results")
        lines += [
            "#block(breakable: false)[",
            "  #table(columns: (2.2fr, 0.9fr, 0.9fr), align: (left, center, right),",
            "    table.header([*Suite*], [*Status*], [*Duration (s)*]),",
        ]
        for suite, status, dur in results:
            kind = "better" if status == "PASS" else "worse"
            lines.append(f"    [{typ_escape(suite)}], [{typ_pill(status, kind)}], [{typ_escape(dur)}],")
        lines += ["  )", "]", ""]

    if micro:
        sec = "02" if results else "01"
        lines += typ_section_heading(sec, "Microbenchmarks")
        lines += [
            "#block(breakable: false)[",
            "  #table(columns: (2.4fr, 1fr, 1fr, 1fr), align: (left, right, right, right),",
            "    table.header([*Benchmark*], [*ns/op*], [*B/op*], [*allocs/op*]),",
        ]
        for name, ns, b_op, allocs in micro:
            lines.append(
                f"    [`{typ_escape(name)}`], [{typ_escape(ns)}], [{typ_escape(b_op)}], [{typ_escape(allocs)}],"
            )
        lines += ["  )", "]", ""]

    return "\n".join(lines).rstrip() + "\n"


def compile_pdf(typ_source: str, pdf_path: Path) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        typ_path = Path(tmp) / "report.typ"
        typ_path.write_text(typ_source, encoding="utf-8")
        sp.run(["typst", "compile", str(typ_path), str(pdf_path)], check=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("run", type=Path)
    ap.add_argument("--title", default=None)
    ap.add_argument("--note", action="append", default=[])
    ap.add_argument(
        "--profile",
        choices=["full", "short"],
        default="full",
        help="report detail level (default: full)",
    )
    ap.add_argument(
        "--format",
        choices=["md", "typ", "pdf", "all"],
        default="md",
        help="output format (default: md to stdout unless --out-dir is set)",
    )
    ap.add_argument("--out-dir", type=Path, default=None, help="directory for report.{md,typ,pdf}")
    ap.add_argument("--date", default=datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d"))
    ap.add_argument("--version", default=None)
    ap.add_argument("--host", default=None)
    ap.add_argument(
        "--extra",
        action="append",
        default=[],
        help="DIR:MODE:LABEL, an extra column from another run (e.g. standalone with more CPUs)",
    )
    ap.add_argument(
        "--label",
        action="append",
        default=[],
        metavar="MODE=LABEL",
        help="rename a base column, e.g. standalone='Go standalone'",
    )
    a = ap.parse_args(argv)

    version_str = a.version or detect_version()
    host_str = a.host if a.host is not None else load_hostprobe(a.run / "hostprobe.tsv")
    summary_path = a.run / "summary.tsv"

    if summary_path.exists():
        title = a.title or "Benchmark: native stack vs obsd standalone vs obsd split"
        modes = list(DEFAULT_MODES)
        for spec in a.label:
            mode, label = spec.split("=", 1)
            modes = [(m, label if m == mode else n) for m, n in modes]
        d = load_summary(summary_path)
        notes = [SCOREBOARD_NOTE, *a.note]
        for spec in a.extra:
            path, mode, label = spec.split(":", 2)
            for (m, size, meas), v in load_summary(Path(path) / "summary.tsv").items():
                if m == mode:
                    d[("extra:" + mode, size, meas)] = v
            modes.append(("extra:" + mode, label))
        md_text = render_markdown(d, modes, title, notes, a.date, version_str, host_str, profile=a.profile)
        typ_text = render_typst(d, modes, title, notes, a.date, version_str, host_str, profile=a.profile)
    else:
        results = load_results(a.run / "results.tsv")
        micro = load_micro(a.run / "micro.txt")
        if not results and not micro:
            raise SystemExit(f"{a.run}: expected summary.tsv or results.tsv/micro.txt")
        title = a.title or "obsd L4 dev verification report"
        md_text = render_dev_markdown(results, micro, title, a.note, a.date, version_str, host_str)
        typ_text = render_dev_typst(results, micro, title, a.note, a.date, version_str, host_str)

    if a.format in ("md", "typ") and a.out_dir is None:
        sys.stdout.write(md_text if a.format == "md" else typ_text)
        return 0

    out_dir = a.out_dir or a.run
    out_dir.mkdir(parents=True, exist_ok=True)
    if a.format in ("md", "all"):
        md_path = out_dir / "report.md"
        md_path.write_text(md_text, encoding="utf-8")
        print(f"wrote {md_path}")
    if a.format == "typ":
        typ_path = out_dir / "report.typ"
        typ_path.write_text(typ_text, encoding="utf-8")
        print(f"wrote {typ_path}")
    elif a.format in ("pdf", "all"):
        pdf_path = out_dir / "report.pdf"
        compile_pdf(typ_text, pdf_path)
        print(f"wrote {pdf_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
