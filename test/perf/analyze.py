"""Analyze obsd pprof bundles, diff two bundles, and run benchmark flame captures."""

from __future__ import annotations

import argparse
import html
import json
import re
import subprocess as sp
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import flamegraph as fg  # noqa: E402

PROFILE_VIEWS: list[tuple[str, str, str | None]] = [
    ("cpu", "cpu.pprof", None),
    ("alloc_space", "allocs.pprof", "alloc_space"),
    ("alloc_objects", "allocs.pprof", "alloc_objects"),
    ("inuse_space", "heap.pprof", "inuse_space"),
    ("inuse_objects", "heap.pprof", "inuse_objects"),
    ("mutex", "mutex.pprof", "delay"),
    ("block", "block.pprof", "delay"),
]

_GOROUTINE_HDR = re.compile(r"^goroutine\s+\d+\s+\[([^\]]+)\]")


def compute_hotspots(
    data: fg.ProfileData, top_n: int = 20
) -> tuple[list[tuple[str, int, float]], list[tuple[str, int, float]]]:
    """Return (top_flat, top_cum) lists of (frame, value, pct_of_total)."""
    flat: Counter[str] = Counter()
    cum: Counter[str] = Counter()
    for stack, val in data.stacks.items():
        if not stack:
            continue
        flat[stack[-1]] += val
        for frame in set(stack):
            cum[frame] += val
    denom = max(data.total, 1)
    top_flat = [(k, v, 100.0 * v / denom) for k, v in flat.most_common(top_n)]
    top_cum = [(k, v, 100.0 * v / denom) for k, v in cum.most_common(top_n)]
    return top_flat, top_cum


def subsystem_breakdown(data: fg.ProfileData) -> list[tuple[str, int, float]]:
    """Aggregate self values by obsd subsystem."""
    by_sub: Counter[str] = Counter()
    for stack, val in data.stacks.items():
        if stack:
            by_sub[fg.classify_frame(stack[-1])] += val
    denom = max(data.total, 1)
    return [(sub, val, 100.0 * val / denom) for sub, val in by_sub.most_common()]


def diagnostic_hints(views: dict[str, fg.ProfileData]) -> list[str]:
    """Generate actionable hints from CPU, allocs, and contention breakdowns."""
    hints: list[str] = []
    if "cpu" in views:
        cpu = views["cpu"]
        subs = dict((s, pct) for s, _, pct in subsystem_breakdown(cpu))
        gc_pct = sum(
            100.0 * val / max(cpu.total, 1)
            for stack, val in cpu.stacks.items()
            if stack
            and any(k in stack[-1] for k in ("runtime.gc", "runtime.mallocgc", "runtime.sweep", "runtime.scan"))
        )
        if gc_pct >= 15.0:
            hints.append(
                f"High GC/allocator CPU ({gc_pct:.1f}%): inspect alloc_space flame graph or tune GOGC/GOMEMLIMIT."
            )
        if subs.get("duckdb", 0.0) >= 40.0:
            hints.append(f"DuckDB/Arrow/cgo dominates CPU ({subs['duckdb']:.1f}%): check batch sizes or SQL plan.")
        if subs.get("runtime", 0.0) >= 25.0:
            hints.append(f"Go runtime/syscalls take {subs['runtime']:.1f}% CPU: check lock/chan/syscall hotspots.")
    for key in ("mutex", "block"):
        if key in views and views[key].total > 0:
            top_flat, _ = compute_hotspots(views[key], top_n=1)
            if top_flat:
                fn, val, _ = top_flat[0]
                hints.append(f"Top {key} contention: `{fn}` ({fg.format_value(val, views[key].unit)}).")
    return hints or ["No severe GC, cgo, or contention anomalies detected in thresholds."]


def parse_goroutines(text: str, top_n: int = 10) -> tuple[int, list[tuple[str, int]], list[tuple[str, int]]]:
    """Parse ``goroutine?debug=2`` output into (total, state_counts, top_stacks)."""
    blocks = [b.strip() for b in text.split("\n\n") if b.strip()]
    states: Counter[str] = Counter()
    stacks: Counter[str] = Counter()
    total = 0
    for blk in blocks:
        lines = blk.splitlines()
        m = _GOROUTINE_HDR.match(lines[0])
        if not m:
            continue
        total += 1
        state = m.group(1).split(",")[0].strip()
        states[state] += 1
        funcs = [ln.strip().split("(")[0] for ln in lines[1:] if ln and not ln.startswith("\t")]
        sig = " <- ".join(funcs[:3]) if funcs else "[unknown]"
        stacks[sig] += 1
    return total, states.most_common(), stacks.most_common(top_n)


def _render_views(bundle: Path, out: Path, binary: Path | None) -> tuple[dict[str, fg.ProfileData], dict[str, Path]]:
    views: dict[str, fg.ProfileData] = {}
    html_files: dict[str, Path] = {}
    for view, fname, sidx in PROFILE_VIEWS:
        src = bundle / fname
        if not src.exists() or src.stat().st_size == 0:
            continue
        data = fg.load_pprof(src, sample_index=sidx, binary=binary)
        if data.total <= 0:
            continue
        views[view] = data
        fg.write_folded(data, out / f"{view}.folded")
        dest = out / f"{view}.html"
        dest.write_text(fg.render_flamegraph_html(data, title=f"{bundle.name} — {view}"))
        html_files[view] = dest
    return views, html_files


def analyze_bundle(bundle: Path, out: Path | None = None, binary: Path | None = None) -> Path:
    """Analyze a pprof bundle and write flame graphs, .folded stacks, summary.md, and index.html."""
    out_dir = (out or bundle).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    views, html_files = _render_views(bundle, out_dir, binary)
    g_info = None
    g_path = bundle / "goroutine.txt"
    if g_path.exists():
        g_info = parse_goroutines(g_path.read_text())

    hints = diagnostic_hints(views)
    md = _build_summary_md(bundle, views, hints, g_info)
    (out_dir / "summary.md").write_text(md)
    (out_dir / "index.html").write_text(_build_dashboard_html(bundle.name, views, html_files, hints, g_info))
    return out_dir


def _build_summary_md(
    bundle: Path,
    views: dict[str, fg.ProfileData],
    hints: list[str],
    g_info: tuple[int, list[tuple[str, int]], list[tuple[str, int]]] | None,
) -> str:
    lines = [f"# Performance Analysis: {bundle.name}\n\n"]
    meta_path = bundle / "meta.json"
    if meta_path.exists():
        meta = json.loads(meta_path.read_text())
        rev = meta.get("host", {}).get("revision", "unknown")
        lines.append(f"- **Captured:** {meta.get('captured_at', '')} | **Revision:** `{rev}`\n")
    lines.append("\n## Diagnostic Hints\n\n")
    for h in hints:
        lines.append(f"- {h}\n")
    for view, data in views.items():
        lines.append(f"\n## {view} (total: {fg.format_value(data.total, data.unit)})\n\n")
        lines.append("### Subsystem Breakdown\n\n| Subsystem | Self | Share |\n|---|---:|---:|\n")
        for sub, val, pct in subsystem_breakdown(data):
            lines.append(f"| `{sub}` | {fg.format_value(val, data.unit)} | {pct:.1f}% |\n")
        top_flat, top_cum = compute_hotspots(data, top_n=15)
        lines.append("\n### Top Self Hotspots\n\n| Function | Self | Share |\n|---|---:|---:|\n")
        for fn, val, pct in top_flat:
            lines.append(f"| `{fn}` | {fg.format_value(val, data.unit)} | {pct:.1f}% |\n")
        lines.append("\n### Top Cumulative Hotspots\n\n| Function | Cum | Share |\n|---|---:|---:|\n")
        for fn, val, pct in top_cum[:10]:
            lines.append(f"| `{fn}` | {fg.format_value(val, data.unit)} | {pct:.1f}% |\n")
    if g_info:
        total, states, stacks = g_info
        lines.append(f"\n## Goroutines ({total} total)\n\n| State | Count |\n|---|---:|\n")
        for st, cnt in states:
            lines.append(f"| `{st}` | {cnt} |\n")
        lines.append("\n### Top Goroutine Signatures\n\n| Stack (top 3 frames) | Count |\n|---|---:|\n")
        for sig, cnt in stacks:
            lines.append(f"| `{sig}` | {cnt} |\n")
    return "".join(lines)


def _build_dashboard_html(
    name: str,
    views: dict[str, fg.ProfileData],
    html_files: dict[str, Path],
    hints: list[str],
    g_info: tuple[int, list[tuple[str, int]], list[tuple[str, int]]] | None,
) -> str:
    tabs = []
    frames = []
    for i, (view, path) in enumerate(html_files.items()):
        data = views[view]
        cls = "active" if i == 0 else ""
        tabs.append(
            f'<button class="tab {cls}" onclick="showTab(\'{view}\', this)">'
            f"{html.escape(view)} ({fg.format_value(data.total, data.unit)})</button>"
        )
        frames.append(f'<iframe id="f-{view}" class="fg {cls}" src="{html.escape(path.name)}"></iframe>')
    hint_html = "".join(f"<li>{html.escape(h)}</li>" for h in hints)
    sub_rows = ""
    if "cpu" in views:
        cpu = views["cpu"]
        sub_rows = "".join(
            f"<tr><td>{html.escape(s)}</td><td>{fg.format_value(v, cpu.unit)}</td><td>{p:.1f}%</td></tr>"
            for s, v, p in subsystem_breakdown(cpu)
        )
    g_summary = f"{g_info[0]} goroutines" if g_info else "n/a"
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><title>obsd Perf Dashboard — {html.escape(name)}</title>
<style>
  body {{ margin:0; font-family:ui-sans-serif,system-ui,sans-serif; background:#11141a; color:#e6edf3; }}
  .top {{ padding:14px 18px; background:#181c24; border-bottom:1px solid #2b313c; display:flex; flex-wrap:wrap; gap:18px; align-items:flex-start; }}
  .card {{ background:#0d1016; border:1px solid #2b313c; border-radius:8px; padding:10px 14px; font-size:12px; }}
  .card h3 {{ margin:0 0 6px 0; font-size:13px; color:#58a6ff; }}
  .tabs {{ padding:8px 18px; background:#181c24; border-bottom:1px solid #2b313c; display:flex; gap:8px; flex-wrap:wrap; }}
  .tab {{ background:#0d1016; color:#e6edf3; border:1px solid #2b313c; border-radius:6px; padding:6px 12px; cursor:pointer; font-size:12px; }}
  .tab.active {{ border-color:#58a6ff; background:#1f2937; }}
  iframe.fg {{ display:none; width:100%; height:calc(100vh - 210px); border:0; }}
  iframe.fg.active {{ display:block; }}
  table {{ border-collapse:collapse; width:100%; }}
  td {{ padding:2px 8px 2px 0; }}
</style>
</head>
<body>
<div class="top">
  <div class="card"><h3>{html.escape(name)}</h3><div>Goroutines: {html.escape(g_summary)}</div><ul>{hint_html}</ul></div>
  <div class="card"><h3>CPU Subsystems</h3><table>{sub_rows or "<tr><td>no cpu profile</td></tr>"}</table></div>
</div>
<div class="tabs">{"".join(tabs)}</div>
{"".join(frames)}
<script>
function showTab(v, btn) {{
  document.querySelectorAll("iframe.fg").forEach(el => el.classList.remove("active"));
  document.querySelectorAll("button.tab").forEach(el => el.classList.remove("active"));
  document.getElementById("f-" + v).classList.add("active");
  btn.classList.add("active");
}}
</script>
</body>
</html>
"""


def diff_bundles(old_dir: Path, new_dir: Path, out: Path, binary: Path | None = None) -> Path:
    """Compare two profile bundles and render differential flame graphs + diff-summary.md."""
    out.mkdir(parents=True, exist_ok=True)
    html_files: dict[str, Path] = {}
    views: dict[str, fg.ProfileData] = {}
    md_lines = [f"# Differential Profile: `{old_dir.name}` -> `{new_dir.name}`\n\n"]
    md_lines.append("| View | Old Total | New Total | Delta |\n|---|---:|---:|---:|\n")
    for view, fname, sidx in PROFILE_VIEWS:
        o_src, n_src = old_dir / fname, new_dir / fname
        if not o_src.exists() or not n_src.exists():
            continue
        o_data = fg.load_pprof(o_src, sample_index=sidx, binary=binary)
        n_data = fg.load_pprof(n_src, sample_index=sidx, binary=binary)
        if o_data.total <= 0 and n_data.total <= 0:
            continue
        diff_pct = 100.0 * (n_data.total - o_data.total) / max(o_data.total, 1)
        md_lines.append(
            f"| `{view}` | {fg.format_value(o_data.total, o_data.unit)} | "
            f"{fg.format_value(n_data.total, n_data.unit)} | {diff_pct:+.1f}% |\n"
        )
        dest = out / f"diff-{view}.html"
        dest.write_text(
            fg.render_diff_flamegraph_html(o_data, n_data, title=f"Diff {view}: {old_dir.name} -> {new_dir.name}")
        )
        html_files[view] = dest
        views[view] = n_data

    (out / "diff-summary.md").write_text("".join(md_lines))
    (out / "index.html").write_text(
        _build_dashboard_html(
            f"diff: {old_dir.name} -> {new_dir.name}",
            views,
            html_files,
            ["Red = regression, Blue = improvement."],
            None,
        )
    )
    return out


def bench_flame(pkg: str, bench: str, benchtime: str, out: Path) -> Path:
    """Run a Go benchmark with CPU/mem/mutex/block profiles and immediately analyze it."""
    out.mkdir(parents=True, exist_ok=True)
    test_bin = out / "bench.test"
    cmd = [
        "go",
        "test",
        "-tags",
        "duckdb_arrow",
        "-c",
        "-o",
        str(test_bin),
        pkg,
    ]
    sp.check_call(cmd)
    run_cmd = [
        str(test_bin),
        "-test.run=^$",
        f"-test.bench={bench}",
        f"-test.benchtime={benchtime}",
        f"-test.cpuprofile={out / 'cpu.pprof'}",
        f"-test.memprofile={out / 'allocs.pprof'}",
        f"-test.mutexprofile={out / 'mutex.pprof'}",
        f"-test.blockprofile={out / 'block.pprof'}",
    ]
    sp.check_call(run_cmd)
    (out / "heap.pprof").write_bytes((out / "allocs.pprof").read_bytes())
    (out / "meta.json").write_text(
        json.dumps(
            {
                "captured_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                "pkg": pkg,
                "bench": bench,
                "benchtime": benchtime,
            },
            indent=2,
        )
        + "\n"
    )
    try:
        return analyze_bundle(out, out=out, binary=test_bin)
    finally:
        test_bin.unlink(missing_ok=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_b = sub.add_parser("bundle", help="analyze a profile.py bundle")
    p_b.add_argument("--dir", required=True, type=Path)
    p_b.add_argument("--out", type=Path)
    p_b.add_argument("--binary", type=Path)

    p_d = sub.add_parser("diff", help="diff two profile bundles")
    p_d.add_argument("--old", required=True, type=Path)
    p_d.add_argument("--new", required=True, type=Path)
    p_d.add_argument("--out", required=True, type=Path)
    p_d.add_argument("--binary", type=Path)

    p_f = sub.add_parser("bench-flame", help="run a Go benchmark and render flame graphs")
    p_f.add_argument("--pkg", default="./internal/store")
    p_f.add_argument("--bench", default=".")
    p_f.add_argument("--benchtime", default="2s")
    p_f.add_argument("--out", type=Path, default=Path(f"bench/profiles/bench-{time.strftime('%Y%m%d-%H%M%S')}"))

    args = ap.parse_args()
    if args.cmd == "bundle":
        res = analyze_bundle(args.dir, out=args.out, binary=args.binary)
    elif args.cmd == "diff":
        res = diff_bundles(args.old, args.new, args.out, binary=args.binary)
    else:
        res = bench_flame(args.pkg, args.bench, args.benchtime, args.out)
    print(f"dashboard: {res / 'index.html'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
