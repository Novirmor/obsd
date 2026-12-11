"""Parse Go pprof profiles / folded stacks and render interactive SVG+HTML flame graphs.

Supports:
- ``go tool pprof -raw`` output (CPU, allocs, heap, mutex, block) without Graphviz
- Standard Brendan Gregg ``.folded`` stack files (``a;b;c 123``)
- Interactive standalone HTML+SVG flame graphs (click-to-zoom, search, Flame/Icicle toggle, tooltips)
- Differential flame graphs (red = regression, blue = improvement)
"""

from __future__ import annotations

import argparse
import html
import json
import re
import subprocess as sp
from dataclasses import dataclass
from pathlib import Path

SUBSYSTEM_COLORS: dict[str, tuple[str, str]] = {
    "store": ("#e06c75", "Store / DuckLake / WAL"),
    "ingest": ("#d19a66", "Ingest / Decoders"),
    "promql": ("#61afef", "PromQL Engine"),
    "logql": ("#56b6c2", "LogQL Engine"),
    "traces": ("#c678dd", "Traces / Jaeger"),
    "scraper": ("#e5c07b", "Scraper / Agent / Ruler"),
    "duckdb": ("#98c379", "DuckDB / Arrow / cgo"),
    "runtime": ("#7f848e", "Go Runtime / Syscall"),
    "prom": ("#528bff", "Prometheus Libs"),
    "http": ("#be5046", "HTTP / gRPC"),
    "other": ("#abb2bf", "Other"),
}

_LOC_RE = re.compile(r"^\s*(\d+):\s+0x[0-9a-fA-F]+(?:\s+M=\d+)?\s*(.*)$")
_INL_RE = re.compile(r"^\s{10,}(.+)$")
_SAMPLE_RE = re.compile(r"^\s*([0-9\s-]+):\s*(.*)$")


@dataclass
class ProfileData:
    stacks: dict[tuple[str, ...], int]
    sample_type: str
    unit: str
    total: int


def classify_frame(name: str) -> str:
    """Classify a Go/C frame name into an obsd subsystem for color-coding."""
    if "internal/store" in name:
        return "store"
    if "internal/ingest" in name:
        return "ingest"
    if "internal/query/promql" in name:
        return "promql"
    if "internal/query/logql" in name:
        return "logql"
    if "internal/query/traces" in name:
        return "traces"
    if any(p in name for p in ("internal/scraper", "internal/agent", "internal/ruler")):
        return "scraper"
    if any(p in name for p in ("duckdb", "arrow", "_Cfunc_", "cgocall", "[c/native]")):
        return "duckdb"
    if name.startswith(("runtime.", "syscall.", "internal/runtime", "internal/poll", "sync.")):
        return "runtime"
    if "github.com/prometheus/" in name:
        return "prom"
    if any(p in name for p in ("net/http", "google.golang.org/grpc")):
        return "http"
    return "other"


def _extract_func_name(rest: str) -> str:
    text = rest.strip()
    if not text or text.startswith(":"):
        return "[c/native]"
    parts = text.split()
    fn = parts[0]
    if fn.startswith(":"):
        return "[c/native]"
    return fn.removeprefix("github.com/novirmor/obsd/")


def _pick_sample_col(header: str, sample_index: str | None) -> tuple[int, str, str]:
    cols = header.strip().split()
    if not cols:
        return 0, "samples", "count"
    if sample_index:
        for i, col in enumerate(cols):
            if col.split("/")[0] == sample_index or col == sample_index:
                parts = col.split("/", 1)
                return i, parts[0], parts[1] if len(parts) > 1 else "count"
    # Default to the last column (e.g. cpu/nanoseconds, alloc_space/bytes, delay/nanoseconds).
    last = cols[-1].split("/", 1)
    return len(cols) - 1, last[0], last[1] if len(last) > 1 else "count"


def parse_pprof_raw(raw_text: str, sample_index: str | None = None) -> ProfileData:
    """Parse ``go tool pprof -raw`` text output into root-to-leaf folded stacks."""
    section = ""
    col_idx, stype, unit = 0, "samples", "count"
    raw_samples: list[tuple[int, list[str]]] = []
    locations: dict[str, list[str]] = {}
    cur_loc: str | None = None

    for line in raw_text.splitlines():
        if line.startswith("Samples:"):
            section = "samples_hdr"
            continue
        if line.startswith("Locations"):
            section = "locations"
            continue
        if line.startswith(("Mappings", "Functions")):
            section = "other"
            cur_loc = None
            continue
        if section == "samples_hdr":
            col_idx, stype, unit = _pick_sample_col(line, sample_index)
            section = "samples"
        elif section == "samples":
            m = _SAMPLE_RE.match(line)
            if m:
                vals = m.group(1).split()
                val = int(vals[col_idx]) if col_idx < len(vals) else 0
                if val > 0:
                    raw_samples.append((val, m.group(2).split()))
        elif section == "locations":
            cur_loc = _parse_location_line(line, locations, cur_loc)

    return _build_profile_data(raw_samples, locations, stype, unit)


def _parse_location_line(line: str, locations: dict[str, list[str]], cur_loc: str | None) -> str | None:
    m = _LOC_RE.match(line)
    if m:
        loc_id = m.group(1)
        locations[loc_id] = [_extract_func_name(m.group(2))]
        return loc_id
    if cur_loc is not None:
        im = _INL_RE.match(line)
        if im:
            locations[cur_loc].append(_extract_func_name(im.group(1)))
    return cur_loc


def _build_profile_data(
    raw_samples: list[tuple[int, list[str]]],
    locations: dict[str, list[str]],
    stype: str,
    unit: str,
) -> ProfileData:
    stacks: dict[tuple[str, ...], int] = {}
    total = 0
    for val, loc_ids in raw_samples:
        frames: list[str] = []
        # pprof samples list leaf -> root; reverse each location's inline chain too.
        for loc_id in reversed(loc_ids):
            loc_frames = locations.get(loc_id, ["[unknown]"])
            frames.extend(reversed(loc_frames))
        if not frames:
            continue
        key = tuple(frames)
        stacks[key] = stacks.get(key, 0) + val
        total += val
    return ProfileData(stacks=stacks, sample_type=stype, unit=unit, total=total)


def load_pprof(path: Path, sample_index: str | None = None, binary: Path | None = None) -> ProfileData:
    """Load a ``.pprof`` file via ``go tool pprof -raw`` or a ``.folded`` file directly."""
    if path.suffix == ".folded":
        return parse_folded(path.read_text())
    cmd = ["go", "tool", "pprof", "-raw"]
    if sample_index:
        cmd.append(f"-sample_index={sample_index}")
    if binary:
        cmd.append(str(binary))
    cmd.append(str(path))
    raw = sp.check_output(cmd, text=True, stderr=sp.PIPE)
    return parse_pprof_raw(raw, sample_index=sample_index)


def parse_folded(text: str) -> ProfileData:
    """Parse standard Brendan Gregg folded stacks (``a;b;c 123``)."""
    stacks: dict[tuple[str, ...], int] = {}
    total = 0
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        parts = stripped.rsplit(None, 1)
        if len(parts) != 2:
            continue
        val = int(parts[1])
        if val <= 0:
            continue
        key = tuple(parts[0].split(";"))
        stacks[key] = stacks.get(key, 0) + val
        total += val
    return ProfileData(stacks=stacks, sample_type="samples", unit="count", total=total)


def write_folded(data: ProfileData, dest: Path) -> None:
    """Write folded stacks sorted by descending value."""
    lines = [f"{';'.join(k)} {v}\n" for k, v in sorted(data.stacks.items(), key=lambda kv: (-kv[1], kv[0]))]
    dest.write_text("".join(lines))


def format_value(val: float, unit: str) -> str:
    """Format a profile value in human-readable units."""
    if unit == "nanoseconds":
        if abs(val) >= 1e9:
            return f"{val / 1e9:.2f}s"
        if abs(val) >= 1e6:
            return f"{val / 1e6:.2f}ms"
        if abs(val) >= 1e3:
            return f"{val / 1e3:.1f}us"
        return f"{val:.0f}ns"
    if unit == "bytes":
        for div, sfx in ((1 << 30, "GiB"), (1 << 20, "MiB"), (1 << 10, "KiB")):
            if abs(val) >= div:
                return f"{val / div:.2f}{sfx}"
        return f"{val:.0f}B"
    if abs(val) >= 1e6:
        return f"{val / 1e6:.2f}M"
    if abs(val) >= 1e3:
        return f"{val / 1e3:.1f}K"
    return f"{val:.0f}"


@dataclass
class _Node:
    name: str
    total: int = 0
    self_val: int = 0
    delta: float = 0.0
    children: dict[str, _Node] | None = None


def _build_tree(stacks: dict[tuple[str, ...], int], deltas: dict[tuple[str, ...], float] | None = None) -> _Node:
    root = _Node(name="root", children={})
    for stack, val in stacks.items():
        d = deltas.get(stack, 0.0) if deltas else 0.0
        root.total += val
        root.delta += d
        cur = root
        for i, frame in enumerate(stack):
            if cur.children is None:
                cur.children = {}
            child = cur.children.get(frame)
            if child is None:
                child = _Node(name=frame, children={})
                cur.children[frame] = child
            child.total += val
            child.delta += d
            if i == len(stack) - 1:
                child.self_val += val
            cur = child
    return root


def _collect_rects(
    node: _Node,
    depth: int,
    x0: float,
    root_total: int,
    out: list[dict[str, object]],
    min_width_frac: float = 0.0008,
) -> int:
    if root_total <= 0 or node.total <= 0:
        return 0
    width = node.total / root_total
    if depth > 0 and width < min_width_frac:
        return 0
    out.append(
        {
            "d": depth,
            "x": round(x0, 6),
            "w": round(width, 6),
            "n": node.name,
            "v": node.total,
            "s": node.self_val,
            "c": classify_frame(node.name),
            "dl": round(node.delta, 6),
        }
    )
    max_d = depth
    if not node.children:
        return max_d
    cx = x0
    for child in sorted(node.children.values(), key=lambda c: (-c.total, c.name)):
        max_d = max(max_d, _collect_rects(child, depth + 1, cx, root_total, out, min_width_frac))
        cx += child.total / root_total
    return max_d


def compute_diff(base: ProfileData, new: ProfileData) -> tuple[ProfileData, dict[tuple[str, ...], float]]:
    """Compute normalized per-stack delta (new_share - base_share) for differential flame graphs."""
    base_tot = max(base.total, 1)
    new_tot = max(new.total, 1)
    all_keys = set(base.stacks) | set(new.stacks)
    merged: dict[tuple[str, ...], int] = {}
    deltas: dict[tuple[str, ...], float] = {}
    total = 0
    for k in all_keys:
        nv = new.stacks.get(k, 0)
        bv = base.stacks.get(k, 0)
        # Keep new's magnitude when present; fallback to base's magnitude for disappeared paths.
        v = nv if nv > 0 else bv
        merged[k] = v
        deltas[k] = (nv / new_tot) - (bv / base_tot)
        total += v
    return ProfileData(stacks=merged, sample_type=new.sample_type, unit=new.unit, total=total), deltas


def render_flamegraph_html(
    data: ProfileData,
    title: str = "obsd Flame Graph",
    diff_deltas: dict[tuple[str, ...], float] | None = None,
) -> str:
    """Render a self-contained interactive HTML+SVG flame graph."""
    tree = _build_tree(data.stacks, diff_deltas)
    rects: list[dict[str, object]] = []
    max_depth = _collect_rects(tree, 0, 0.0, max(tree.total, 1), rects)
    palette = {k: v[0] for k, v in SUBSYSTEM_COLORS.items()}
    legend = "".join(
        f'<span class="leg"><i style="background:{col}"></i>{html.escape(lbl)}</span>'
        for col, lbl in SUBSYSTEM_COLORS.values()
    )
    if diff_deltas is not None:
        legend = (
            '<span class="leg"><i style="background:#e05252"></i>Regression (+%)</span>'
            '<span class="leg"><i style="background:#4c8eda"></i>Improvement (-%)</span>'
            '<span class="leg"><i style="background:#b8bec8"></i>Unchanged</span>'
        )
    payload = json.dumps(
        {
            "title": title,
            "total": data.total,
            "unit": data.unit,
            "sampleType": data.sample_type,
            "maxDepth": max_depth,
            "diffMode": diff_deltas is not None,
            "palette": palette,
            "rects": rects,
        },
        separators=(",", ":"),
    )
    return (
        _HTML_TEMPLATE.replace("__TITLE__", html.escape(title))
        .replace("__LEGEND__", legend)
        .replace("__DATA__", payload)
    )


def render_diff_flamegraph_html(base: ProfileData, new: ProfileData, title: str = "obsd Diff Flame Graph") -> str:
    """Render a differential flame graph comparing base vs new."""
    merged, deltas = compute_diff(base, new)
    return render_flamegraph_html(merged, title=title, diff_deltas=deltas)


_HTML_TEMPLATE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>__TITLE__</title>
<style>
  :root { --bg:#11141a; --panel:#181c24; --fg:#e6edf3; --muted:#8b949e; --border:#2b313c; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--fg); }
  header { padding:12px 16px; background:var(--panel); border-bottom:1px solid var(--border); display:flex; flex-wrap:wrap; gap:10px; align-items:center; }
  header h1 { font-size:15px; margin:0 12px 0 0; font-weight:600; }
  input, button { background:#0d1016; color:var(--fg); border:1px solid var(--border); border-radius:6px; padding:5px 10px; font-size:12px; }
  button { cursor:pointer; }
  button:hover { border-color:#58a6ff; }
  .meta { font-size:12px; color:var(--muted); margin-left:auto; }
  .legend { padding:8px 16px; display:flex; flex-wrap:wrap; gap:12px; font-size:11px; color:var(--muted); border-bottom:1px solid var(--border); }
  .leg { display:inline-flex; align-items:center; gap:5px; }
  .leg i { width:10px; height:10px; display:inline-block; border-radius:2px; }
  #wrap { padding:12px 16px; overflow-x:auto; }
  svg { width:100%; display:block; user-select:none; }
  .f rect { stroke:#11141a; stroke-width:0.6; cursor:pointer; }
  .f:hover rect { stroke:#fff; stroke-width:1.1; }
  .f text { font-size:11px; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; fill:#11141a; pointer-events:none; }
  .f.dim { opacity:0.25; }
  .f.hit rect { stroke:#ffd166; stroke-width:1.5; }
  #tip { position:fixed; pointer-events:none; display:none; background:#0d1016ee; border:1px solid var(--border); padding:8px 10px; border-radius:6px; font-size:12px; max-width:520px; word-break:break-all; z-index:9; }
</style>
</head>
<body>
<header>
  <h1>__TITLE__</h1>
  <input id="q" placeholder="Search frame (substring or regex)..." size="28">
  <button id="reset">Reset Zoom</button>
  <button id="flip">Icicle View</button>
  <span class="meta" id="status"></span>
</header>
<div class="legend">__LEGEND__</div>
<div id="wrap"><svg id="svg"></svg></div>
<div id="tip"></div>
<script>
const D = __DATA__;
const ROW_H = 19;
let zoomX = 0, zoomW = 1, icicle = false, query = "";
const svg = document.getElementById("svg");
const tip = document.getElementById("tip");
const status = document.getElementById("status");

function fmt(v) {
  const u = D.unit;
  if (u === "nanoseconds") {
    if (Math.abs(v) >= 1e9) return (v/1e9).toFixed(2) + "s";
    if (Math.abs(v) >= 1e6) return (v/1e6).toFixed(2) + "ms";
    if (Math.abs(v) >= 1e3) return (v/1e3).toFixed(1) + "us";
    return v.toFixed(0) + "ns";
  }
  if (u === "bytes") {
    if (Math.abs(v) >= 1<<30) return (v/(1<<30)).toFixed(2) + "GiB";
    if (Math.abs(v) >= 1<<20) return (v/(1<<20)).toFixed(2) + "MiB";
    if (Math.abs(v) >= 1<<10) return (v/(1<<10)).toFixed(2) + "KiB";
    return v.toFixed(0) + "B";
  }
  return v >= 1e6 ? (v/1e6).toFixed(2)+"M" : v >= 1e3 ? (v/1e3).toFixed(1)+"K" : v.toFixed(0);
}

function diffColor(dl) {
  const mag = Math.min(1, Math.abs(dl) * 8);
  if (Math.abs(dl) < 0.001) return "#b8bec8";
  if (dl > 0) return `rgb(235,${Math.round(180 - 110*mag)},${Math.round(180 - 110*mag)})`;
  return `rgb(${Math.round(180 - 110*mag)},${Math.round(205 - 70*mag)},235)`;
}

function render() {
  const W = Math.max(960, document.getElementById("wrap").clientWidth - 32);
  const H = (D.maxDepth + 2) * ROW_H;
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
  svg.style.height = H + "px";
  let re = null;
  if (query) { try { re = new RegExp(query, "i"); } catch { re = null; } }
  let hitSum = 0;
  const parts = [];
  for (const r of D.rects) {
    const x1 = r.x, x2 = r.x + r.w;
    if (x2 <= zoomX || x1 >= zoomX + zoomW) continue;
    const vx = Math.max(0, (x1 - zoomX) / zoomW) * W;
    const vw = (Math.min(zoomX + zoomW, x2) - Math.max(zoomX, x1)) / zoomW * W;
    if (vw < 0.7) continue;
    const y = icicle ? r.d * ROW_H : (D.maxDepth - r.d) * ROW_H;
    const fill = D.diffMode ? diffColor(r.dl) : (D.palette[r.c] || "#abb2bf");
    let cls = "f";
    if (re) {
      if (re.test(r.n)) { cls += " hit"; hitSum += r.s; }
      else cls += " dim";
    }
    const label = vw > 44 ? r.n.slice(0, Math.floor(vw / 6.6)) : "";
    parts.push(`<g class="${cls}" data-x="${r.x}" data-w="${r.w}" data-n="${esc(r.n)}" data-v="${r.v}" data-s="${r.s}" data-c="${r.c}" data-dl="${r.dl}"><rect x="${vx.toFixed(1)}" y="${y}" width="${vw.toFixed(1)}" height="${ROW_H-1}" fill="${fill}" rx="2"/><text x="${(vx+3).toFixed(1)}" y="${y+13}">${esc(label)}</text></g>`);
  }
  svg.innerHTML = parts.join("");
  const baseMsg = `Total: ${fmt(D.total)} (${D.sampleType})`;
  status.textContent = re ? `${baseMsg} | Matched self: ${(100*hitSum/Math.max(D.total,1)).toFixed(2)}%` : baseMsg;
}

function esc(s) {
  return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;");
}

svg.addEventListener("click", (e) => {
  const g = e.target.closest("g.f");
  if (!g) return;
  zoomX = parseFloat(g.dataset.x);
  zoomW = parseFloat(g.dataset.w);
  render();
});

svg.addEventListener("mousemove", (e) => {
  const g = e.target.closest("g.f");
  if (!g) { tip.style.display = "none"; return; }
  const v = parseFloat(g.dataset.v), s = parseFloat(g.dataset.s), dl = parseFloat(g.dataset.dl);
  const pct = (100 * v / Math.max(D.total, 1)).toFixed(2);
  const spct = (100 * s / Math.max(D.total, 1)).toFixed(2);
  let extra = D.diffMode ? `<br>Delta: <b>${(dl*100 >= 0 ? "+" : "")}${(dl*100).toFixed(2)}%</b>` : "";
  tip.innerHTML = `<b>${esc(g.dataset.n)}</b><br>Subsystem: ${esc(g.dataset.c)}<br>Total: ${fmt(v)} (${pct}%) | Self: ${fmt(s)} (${spct}%)${extra}`;
  tip.style.display = "block";
  tip.style.left = Math.min(window.innerWidth - 360, e.clientX + 14) + "px";
  tip.style.top = Math.min(window.innerHeight - 100, e.clientY + 14) + "px";
});
svg.addEventListener("mouseleave", () => { tip.style.display = "none"; });

document.getElementById("reset").onclick = () => { zoomX = 0; zoomW = 1; render(); };
document.getElementById("flip").onclick = (e) => { icicle = !icicle; e.target.textContent = icicle ? "Flame View" : "Icicle View"; render(); };
document.getElementById("q").oninput = (e) => { query = e.target.value.trim(); render(); };
window.addEventListener("resize", render);
render();
</script>
</body>
</html>
"""


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--in", dest="inp", required=True, type=Path, help="input .pprof or .folded file")
    ap.add_argument("--out", required=True, type=Path, help="output .html file")
    ap.add_argument("--diff-base", type=Path, help="optional baseline .pprof/.folded for differential flame graph")
    ap.add_argument(
        "--sample-index", help="pprof sample index (e.g. cpu, alloc_space, alloc_objects, inuse_space, delay)"
    )
    ap.add_argument("--binary", type=Path, help="optional Go binary for local symbolization")
    ap.add_argument("--folded", type=Path, help="optional path to write .folded stacks")
    ap.add_argument("--title", help="custom HTML title")
    args = ap.parse_args()

    new_data = load_pprof(args.inp, sample_index=args.sample_index, binary=args.binary)
    if args.folded:
        args.folded.parent.mkdir(parents=True, exist_ok=True)
        write_folded(new_data, args.folded)

    title = args.title or f"obsd Flame Graph ({args.inp.name})"
    if args.diff_base:
        base_data = load_pprof(args.diff_base, sample_index=args.sample_index, binary=args.binary)
        html_out = render_diff_flamegraph_html(base_data, new_data, title=title)
    else:
        html_out = render_flamegraph_html(new_data, title=title)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(html_out)
    print(f"wrote {args.out} (total={format_value(new_data.total, new_data.unit)})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
