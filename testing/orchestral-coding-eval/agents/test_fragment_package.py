import unittest
from pathlib import Path

import fragment_package
from exercise_receipts import read
from exercises import HERE, sha


class PackageTests(unittest.TestCase):
    def test_archived_recovery_and_split_stream_receipts(self):
        receipt = read(HERE.parent / "reports/2026-12-26-fragment-package.json")
        self.assertEqual(receipt["driver"], sha(Path(fragment_package.__file__)))
        fragment_package.check(receipt)
