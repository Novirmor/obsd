"""Tests for checkdocs.py's matching rules (no repository needed)."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import checkdocs  # noqa: E402


class TaskRefsTest(unittest.TestCase):
    def test_inline_and_fenced(self):
        text = "Run `task test:l1` first.\n\n```bash\ntask ci   # gate\n$ task perf:ab BASE=a NEW=b\n```\n"
        self.assertEqual(checkdocs.task_refs(text), {"test:l1", "ci", "perf:ab"})

    def test_prose_line_is_not_a_command(self):
        self.assertEqual(checkdocs.task_refs("the\ntask keeps that check off\n"), set())

    def test_namespace_reference_skipped(self):
        self.assertEqual(checkdocs.task_refs("Dedicated VPS (`task vps:*`)"), set())

    def test_flags_are_not_names(self):
        self.assertEqual(checkdocs.task_refs("`task --list` shows everything"), set())


class PatternsTest(unittest.TestCase):
    def test_env_and_metric_names(self):
        text = 'os.Getenv("OBSD_WAL_DIR") and obsd_flushes_total{signal="x"}'
        self.assertEqual(checkdocs.ENV_RE.findall(text), ["OBSD_WAL_DIR"])
        self.assertEqual(checkdocs.METRIC_RE.findall(text), ["obsd_flushes_total"])


if __name__ == "__main__":
    unittest.main()
