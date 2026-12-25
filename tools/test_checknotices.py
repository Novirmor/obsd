import unittest

import checknotices

NOTICES = """| example.com/a | MIT | https://example.com/a/blob/v1.2.3/LICENSE |
| example.com/b/sub | MIT | https://example.com/b/blob/0123456789ab/LICENSE |
"""


class Notices(unittest.TestCase):
    def test_match(self):
        modules = {"example.com/a": "v1.2.3", "example.com/b": "v0.0.0-20260102030405-0123456789ab"}
        self.assertEqual(checknotices.check(modules, NOTICES), [])

    def test_other_version(self):
        self.assertIn("another version", checknotices.check({"example.com/a": "v1.2.4"}, NOTICES)[0])

    def test_missing(self):
        self.assertIn("not listed", checknotices.check({"example.com/ab": "v1.0.0"}, NOTICES)[0])


if __name__ == "__main__":
    unittest.main()
