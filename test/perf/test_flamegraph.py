"""Unit tests for flamegraph.py and analyze.py."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import analyze
import flamegraph as fg

SAMPLE_RAW = """PeriodType: cpu nanoseconds
Period: 10000000
Samples:
samples/count cpu/nanoseconds
         3   30000000: 1 2 3
         2   20000000: 4 2 3
Locations
     1: 0x100 M=1 github.com/duckdb/duckdb-go-bindings._Cfunc_duckdb_append _cgo.go:10:0 s=0
     2: 0x200 M=1 github.com/novirmor/obsd/internal/store.Append store.go:50:0 s=0
     3: 0x300 M=1 github.com/novirmor/obsd/internal/ingest.WriteSeries service.go:90:0 s=0
     4: 0x400 M=1 runtime.mallocgc malloc.go:100:0 s=0
Mappings
"""

SAMPLE_GOROUTINES = """goroutine 1 [running]:
github.com/novirmor/obsd/internal/store.Append(0x1)
\t/src/store.go:10 +0x20

goroutine 2 [chan receive]:
github.com/novirmor/obsd/internal/ingest.loop(0x2)
\t/src/ingest.go:20 +0x30

goroutine 3 [chan receive]:
github.com/novirmor/obsd/internal/ingest.loop(0x3)
\t/src/ingest.go:20 +0x30
"""


class FlamegraphTest(unittest.TestCase):
    def test_parse_pprof_raw_and_folded_roundtrip(self):
        data = fg.parse_pprof_raw(SAMPLE_RAW)
        self.assertEqual(data.total, 50000000)
        self.assertEqual(data.unit, "nanoseconds")
        self.assertEqual(
            data.stacks[
                (
                    "internal/ingest.WriteSeries",
                    "internal/store.Append",
                    "github.com/duckdb/duckdb-go-bindings._Cfunc_duckdb_append",
                )
            ],
            30000000,
        )
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "out.folded"
            fg.write_folded(data, p)
            parsed = fg.parse_folded(p.read_text())
            self.assertEqual(parsed.total, data.total)
            self.assertEqual(len(parsed.stacks), 2)

    def test_classify_frame(self):
        self.assertEqual(fg.classify_frame("internal/store.Append"), "store")
        self.assertEqual(fg.classify_frame("internal/query/promql.Eval"), "promql")
        self.assertEqual(fg.classify_frame("github.com/duckdb/duckdb-go-bindings._Cfunc_x"), "duckdb")
        self.assertEqual(fg.classify_frame("runtime.mallocgc"), "runtime")

    def test_render_html_and_diff(self):
        base = fg.parse_pprof_raw(SAMPLE_RAW)
        new_raw = SAMPLE_RAW.replace("2   20000000: 4 2 3", "6   60000000: 4 2 3")
        new = fg.parse_pprof_raw(new_raw)
        single_html = fg.render_flamegraph_html(base, title="Single Test")
        self.assertIn("Single Test", single_html)
        self.assertIn("internal/store.Append", single_html)
        diff_html = fg.render_diff_flamegraph_html(base, new, title="Diff Test")
        self.assertIn('"diffMode":true', diff_html)
        self.assertIn("Regression (+%)", diff_html)

    def test_parse_goroutines_and_analyze_bundle(self):
        total, states, sigs = analyze.parse_goroutines(SAMPLE_GOROUTINES)
        self.assertEqual(total, 3)
        self.assertEqual(states[0], ("chan receive", 2))
        self.assertEqual(sigs[0][1], 2)

        with tempfile.TemporaryDirectory() as tmp:
            bdir = Path(tmp) / "bundle"
            bdir.mkdir()
            (bdir / "goroutine.txt").write_text(SAMPLE_GOROUTINES)
            data = fg.parse_pprof_raw(SAMPLE_RAW)
            fg.write_folded(data, bdir / "cpu.folded")
            # Directly invoke summary/dashboard helpers with parsed views.
            views = {"cpu": data}
            html_file = bdir / "cpu.html"
            html_file.write_text(fg.render_flamegraph_html(data))
            hints = analyze.diagnostic_hints(views)
            md = analyze._build_summary_md(bdir, views, hints, (total, states, sigs))
            self.assertIn("Subsystem Breakdown", md)
            self.assertIn("Top Self Hotspots", md)
            dash = analyze._build_dashboard_html("bundle", views, {"cpu": html_file}, hints, (total, states, sigs))
            self.assertIn("cpu.html", dash)
