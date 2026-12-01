"""Tests for checklinks.py's link rules (no repository needed)."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import checklinks  # noqa: E402

FILES = {"docs/testing.md", "README.md", "docs/a b.md"}


def exists(p: str) -> bool:
    return p in FILES


class BrokenLinksTest(unittest.TestCase):
    def test_relative_links_resolve_from_the_file(self):
        text = "[t](testing.md) [r](../README.md) [x](missing.md)"
        self.assertEqual(checklinks.broken_links("docs/index.md", text, exists), ["missing.md"])

    def test_urls_and_fences_skipped(self):
        text = "[u](https://x.org/y) [abs](/etc)\n```\n[f](nope.md)\n```\n"
        self.assertEqual(checklinks.broken_links("docs/index.md", text, exists), [])

    def test_escaped_paths(self):
        self.assertEqual(checklinks.broken_links("docs/index.md", "[s](a%20b.md)", exists), [])

    def test_anchors(self):
        docs = {
            "docs/testing.md": "# Testing\n## The local gate\n## Self `metrics` (L1)\n## Notes\n## Notes\n```\n# not a heading\n```\n"
        }
        text = (
            "[a](testing.md#the-local-gate) [b](testing.md#self-metrics-l1) [c](testing.md#notes-1)"
            " [d](testing.md#gone) [e](testing.md#not-a-heading) [f](#intro) [g](#missing)\n# Intro\n"
        )
        bad = checklinks.broken_links("docs/index.md", text, exists, docs.__getitem__)
        self.assertEqual(bad, ["testing.md#gone", "testing.md#not-a-heading", "#missing"])

    def test_slug(self):
        self.assertEqual(checklinks.slug("Performance and VPS"), "performance-and-vps")
        self.assertEqual(
            checklinks.slug("1. DuckLake is the load-bearing dependency"), "1-ducklake-is-the-load-bearing-dependency"
        )


if __name__ == "__main__":
    unittest.main()
