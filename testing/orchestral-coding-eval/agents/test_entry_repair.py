"""Offline controls for the public regressions. Requires macOS for sandbox probes."""

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from entry_repair_review import exact
from entry_repair_screen import ORDER, driver, prompt, setup


@unittest.skipUnless(
    sys.platform == "darwin" and Path("/opt/homebrew/bin/python3").exists(),
    "macOS probe environment",
)
class EntryRepair(unittest.TestCase):
    def setUp(self):
        for d in (driver.CASES, driver.CONTRACT, driver.EXTRA):
            ctx = patch.dict(d)
            ctx.start()
            self.addCleanup(ctx.stop)
        setup()

    def test_each_defect_is_independent_of_the_green_default_suite(self):
        for case in ORDER:
            with self.subTest(case=case):
                self.assertNotIn(".py", prompt(driver.CASES[case]))
                for first in (True, False):
                    for second in (True, False):
                        files = driver.fixture(case, first, second)
                        self.assertEqual(driver.suite(files), [1, 0, 0, True, 0])
                        self.assertEqual(exact(case, files), [first and second, first])

    def test_json_equivalent_lists_are_not_pairs(self):
        files = driver.fixture("tenants", True, True)
        files["logic.py"] = files["logic.py"].replace(
            "result.append((tenant, number))", "result.append([tenant, number])"
        )
        self.assertEqual(driver.behavior("tenants", files), [True, True])
        self.assertEqual(exact("tenants", files), [False, False])
