import unittest

import checkchart

SOURCE = 'package server\n\nvar Version = "1.2.3"\n'


class Versions(unittest.TestCase):
    def test_match(self):
        self.assertEqual(checkchart.check_versions('version: 1.2.3\nappVersion: "1.2.3"\n', SOURCE), [])

    def test_mismatch(self):
        errors = checkchart.check_versions('version: 1.2.3\nappVersion: "1.2.2"\n', SOURCE)
        self.assertEqual(len(errors), 1)
        self.assertIn("appVersion must be 1.2.3", errors[0])

    def test_missing(self):
        self.assertEqual(len(checkchart.check_versions("name: obsd\n", SOURCE)), 2)


if __name__ == "__main__":
    unittest.main()
