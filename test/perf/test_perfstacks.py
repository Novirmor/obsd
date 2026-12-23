"""Tests for test/perf/perfstacks.py."""

from __future__ import annotations

import unittest

from perfstacks import simplify, stacks

SCRIPT = """obsd 11        250
\t  5e56000 duckdb::Sort<int, duckdb::Vec<long> >::Run(duckdb::Chunk&) (/bin/obsd)
\t   e4d512 github.com/novirmor/obsd/internal/store.(*Store).flushTable (/bin/obsd)

obsd 12        100
\t        1 [unknown] (/usr/lib/libc.so.6)
"""


class PerfStacks(unittest.TestCase):
    def test_folds_root_first_and_keeps_go_names(self) -> None:
        got = list(stacks(SCRIPT.splitlines()))
        want = ["github.com/novirmor/obsd/internal/store.(*Store).flushTable", "duckdb::Sort::Run"]
        self.assertEqual(got, [(want, 250), (["[libc.so.6]"], 100)])

    def test_drops_the_return_type(self) -> None:
        self.assertEqual(simplify("void duckdb::Copy<long>(int)", "obsd"), "duckdb::Copy")


if __name__ == "__main__":
    unittest.main()
