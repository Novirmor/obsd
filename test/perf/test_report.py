"""Unit tests for test/perf/report.py (Markdown and Typst/PDF output)."""

import contextlib
import csv
import io
import os
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import report


def write_sample_run(root: Path) -> None:
    rows = [
        ("reference", "2000", "metrics", "800000", "800000", "2"),
        ("standalone", "2000", "metrics", "600000", "600000", "2"),
        ("split", "2000", "metrics", "550000", "550000", "2"),
        ("reference", "2000", "logs", "120000", "120000", "2"),
        ("standalone", "2000", "logs", "150000", "150000", "2"),
        ("split", "2000", "logs", "140000", "140000", "2"),
        ("reference", "2000", "traces", "400000", "400000", "2"),
        ("standalone", "2000", "traces", "420000", "420000", "2"),
        ("split", "2000", "traces", "380000", "380000", "2"),
        ("reference", "2000", "grouped rate", "45.0", "60.0", "2"),
        ("standalone", "2000", "grouped rate", "32.0", "41.0", "2"),
        ("split", "2000", "grouped rate", "38.0", "48.0", "2"),
        ("reference", "2000", "log count", "180.0", "220.0", "2"),
        ("standalone", "2000", "log count", "25.0", "35.0", "2"),
        ("split", "2000", "log count", "31.0", "44.0", "2"),
        ("reference", "2000", "service", "120.0", "150.0", "2"),
        ("standalone", "2000", "service", "18.0", "24.0", "2"),
        ("split", "2000", "service", "22.0", "30.0", "2"),
        ("reference", "mixed", "all", "90.0", "140.0", "2"),
        ("standalone", "mixed", "all", "70.0", "110.0", "2"),
        ("split", "mixed", "all", "85.0", "130.0", "2"),
        ("reference", "freshness", "log marker", "10.0", "10.0", "2"),
        ("standalone", "freshness", "log marker", "20.0", "20.0", "2"),
        ("split", "freshness", "log marker", "45.0", "45.0", "2"),
        ("reference", "peak", "working set", "420.0", "420.0", "2"),
        ("standalone", "peak", "working set", "285.0", "285.0", "2"),
        ("split", "peak", "working set", "390.0", "390.0", "2"),
        ("reference", "2000", "explicit flush", "1.0", "1.0", "3"),
    ]
    with (root / "summary.tsv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, delimiter="\t")
        w.writerow(["mode", "size/phase", "measurement", "median", "p95", "n"])
        w.writerows(rows)
    (root / "hostprobe.tsv").write_text(
        "cpu.model\tAMD EPYC 7763\nhost.cpus\t4\nhost.kernel\t6.12.0\n", encoding="utf-8"
    )


class ReportTest(unittest.TestCase):
    def test_markdown_contains_metadata_and_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_sample_run(root)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = report.main([str(root), "--date", "2026-11-30", "--version", "v0.1.0", "--note", "Test note"])
            self.assertEqual(rc, 0)
            md = buf.getvalue()
            self.assertIn("# Benchmark: native stack vs obsd standalone vs obsd split", md)
            self.assertIn("| Version | `v0.1.0` |", md)
            self.assertIn("| Host | AMD EPYC 7763 (4 vCPU), Linux 6.12.0 |", md)
            self.assertIn("> Test note", md)
            self.assertIn("## Highlights", md)
            self.assertIn("## 1. Executive summary", md)
            self.assertIn("Large ingest: logs (lines/s)", md)
            self.assertIn("285 MiB", md)

    def test_all_formats_write_markdown_and_pdf(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_sample_run(root)
            out_dir = root / "out"
            rc = report.main([str(root), "--format", "all", "--out-dir", str(out_dir), "--version", "v0.1.0"])
            self.assertEqual(rc, 0)
            md_path = out_dir / "report.md"
            pdf_path = out_dir / "report.pdf"
            self.assertTrue(md_path.exists())
            self.assertTrue(pdf_path.exists())
            pdf_bytes = pdf_path.read_bytes()
            self.assertTrue(pdf_bytes.startswith(b"%PDF-"))
            self.assertGreater(len(pdf_bytes), 5000)

    def test_short_profile_from_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_sample_run(root)
            out_dir = root / "out"
            rc = report.main(
                [str(root), "--profile", "short", "--format", "all", "--out-dir", str(out_dir), "--version", "v0.1.0"]
            )
            self.assertEqual(rc, 0)
            md = (out_dir / "report.md").read_text(encoding="utf-8")
            self.assertIn("## 1. Executive summary", md)
            self.assertNotIn("Queries on a quiet stack", md)
            self.assertTrue((out_dir / "report.pdf").read_bytes().startswith(b"%PDF-"))

    def test_l4_dev_report_from_results_and_micro(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (root / "results.tsv").open("w", encoding="utf-8", newline="") as fh:
                w = csv.writer(fh, delimiter="\t")
                w.writerow(["suite", "status", "duration_s"])
                w.writerow(["test:integration", "PASS", "42"])
                w.writerow(["test:e2e", "PASS", "95"])
            (root / "micro.txt").write_text(
                "BenchmarkMetricsIngest-4    100    12345 ns/op    4096 B/op    32 allocs/op\n",
                encoding="utf-8",
            )
            out_dir = root / "out"
            rc = report.main(
                [str(root), "--profile", "short", "--format", "all", "--out-dir", str(out_dir), "--version", "v0.1.0"]
            )
            self.assertEqual(rc, 0)
            md = (out_dir / "report.md").read_text(encoding="utf-8")
            self.assertIn("# obsd L4 dev verification report", md)
            self.assertIn("## 1. Suite results", md)
            self.assertIn("| test:integration | **PASS** | 42 |", md)
            self.assertIn("## 2. Microbenchmarks", md)
            self.assertIn("`BenchmarkMetricsIngest-4`", md)
            self.assertTrue((out_dir / "report.pdf").read_bytes().startswith(b"%PDF-"))

    def test_detect_version_falls_back_to_version_file(self):
        orig_cwd = Path.cwd()
        # Under a git hook GIT_DIR points at the repository, and git describe
        # would then succeed outside it.
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        with tempfile.TemporaryDirectory() as tmp, unittest.mock.patch.dict(os.environ, env, clear=True):
            root = Path(tmp)
            (root / ".version").write_text("v0.1.0\n", encoding="utf-8")
            try:
                os.chdir(root)
                self.assertEqual(report.detect_version(), "v0.1.0")
            finally:
                os.chdir(orig_cwd)


if __name__ == "__main__":
    unittest.main()
