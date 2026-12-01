"""Tests for checkgodfiles.py."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import checkgodfiles  # noqa: E402


class TooLongTest(unittest.TestCase):
    def test_limits(self):
        n = checkgodfiles.MAX_LINES
        files = {"a.go": "x\n" * n, "b.go": "x\n" * (n + 1), "b_test.go": "x\n" * (n * 3), "c.py": "x\n" * (n * 3)}
        got = checkgodfiles.too_long(list(files), files.__getitem__)
        self.assertEqual(got, [("b.go", n + 1)])


if __name__ == "__main__":
    unittest.main()
