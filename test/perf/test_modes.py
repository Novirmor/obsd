"""Unit tests for the modes/summarize tooling: python3 test/perf/test_modes.py."""

import contextlib
import csv
import io
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import modes
import summarize


class PassOrdersTest(unittest.TestCase):
    def test_modes_keep_forward_reverse(self):
        cases = ["standalone", "split", "reference"]
        self.assertEqual(modes.pass_orders(cases, 2, False), [cases, list(reversed(cases))])

    def test_two_stages_keep_forward_reverse(self):
        self.assertEqual(modes.pass_orders(["base", "new"], 2, True), [["base", "new"], ["new", "base"]])

    def test_three_stages_four_passes_balance_positions(self):
        cases = ["base", "mid", "new"]
        orders = modes.pass_orders(cases, 4, True)
        self.assertEqual(len(orders), 4)
        counts = {case: Counter() for case in cases}
        for order in orders:
            self.assertEqual(sorted(order), sorted(cases))
            for position, case in enumerate(order):
                counts[case][position] += 1
        for case, got in counts.items():
            self.assertEqual(set(got), {0, 1, 2}, case)
            self.assertLessEqual(max(got.values()) - min(got.values()), 1, case)

    def test_full_cycle_visits_each_position_equally(self):
        cases = ["a", "b", "c"]
        counts = {case: Counter() for case in cases}
        for order in modes.pass_orders(cases, 6, True):
            for position, case in enumerate(order):
                counts[case][position] += 1
        for case, got in counts.items():
            self.assertEqual(set(got.values()), {2}, case)


class SummarizeTest(unittest.TestCase):
    def test_ingest_rows_keep_pass_and_position(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with (root / "schedule.tsv").open("w") as f:
                w = csv.writer(f, delimiter="\t")
                w.writerow(["pass", "position", "stage", "image"])
                w.writerow([1, 1, "base", "img:base"])
                w.writerow([1, 2, "new", "img:new"])
                w.writerow([2, 1, "new", "img:new"])
                w.writerow([2, 2, "base", "img:base"])
            for trial, throughput in (("1-base", 100), ("1-new", 110), ("2-new", 120), ("2-base", 90)):
                d = root / trial
                d.mkdir()
                with (d / "replay.tsv").open("w") as f:
                    f.write("PHASE\t1.000000\tidle\n")
                    f.write(f"INGEST\t2000\tstandalone\tlogs\t100\t1.0\t{throughput}\n")
                    f.write("PHASE\t2.000000\tdone\n")
                with (d / "memory.csv").open("w") as f:
                    f.write("unix,standalone\n1.5,1048576\n")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                summarize.summarize(root)
            rows = list(csv.DictReader(io.StringIO(buf.getvalue()), delimiter="\t"))
            got = {(r["mode"], r["size/phase"]): r["median"] for r in rows if r["measurement"] == "logs"}
            self.assertEqual(got[("base", "2000 pass 1 pos 1")], "100.00")
            self.assertEqual(got[("new", "2000 pass 1 pos 2")], "110.00")
            self.assertEqual(got[("new", "2000 pass 2 pos 1")], "120.00")
            self.assertEqual(got[("base", "2000 pass 2 pos 2")], "90.00")
            self.assertEqual(got[("base", "2000")], "95.00")


if __name__ == "__main__":
    unittest.main()
