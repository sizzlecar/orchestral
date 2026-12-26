import unittest
from pathlib import Path

import retention_package as package
from exercises import sha


class RetentionArchive(unittest.TestCase):
    def setUp(self):
        self.data = package.baseline("retention-package")

    def test_archive_contains_the_tested_cli(self):
        package.check(self.data)
        self.assertEqual(self.data["driver"], sha(Path(package.__file__)))
        self.assertEqual(len(self.data["history"]["runs"]), 26)
        self.assertEqual(
            sum(all(r["complete_prefix"]) for r in self.data["history"]["runs"]), 10
        )
        self.assertEqual(
            self.data["native"]["mismatches"], [[0, "subtests"], [1, "subtests"]]
        )
        self.assertEqual(len(self.data["native"]["upgrades"]), 4)
        self.assertTrue(
            all(r["executions"] == 1 for r in self.data["native"]["upgrades"])
        )

    def test_rejects_substituted_executable(self):
        self.data["history"]["binaries"][1] = "0" * 64
        with self.assertRaises(AssertionError):
            package.check(self.data)

    def test_rejects_missing_or_changed_effects(self):
        for name in ("counts", "events", "native"):
            with self.subTest(name=name):
                data = package.baseline("retention-package")
                data[name]["rows"].pop()
                with self.assertRaises((AssertionError, ValueError)):
                    package.check(data)
