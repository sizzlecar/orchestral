"""Audit the optional pytest helper with PYTEST_EVENT_REPORT=<event checks JSON>."""

import json
import os
import unittest
from pathlib import Path

import pytest_event_checks as checks
from exercises import sha


class PytestEventChecks(unittest.TestCase):
    def setUp(self):
        self.cases = {case[0]: case for case in checks.suite()}

    def test_original_cases_and_extra_exits(self):
        self.assertEqual(len(self.cases), 30)
        self.assertEqual(list(self.cases.values())[:25], list(checks.reports.cases()))
        for name, (_, events, markers, raw, code) in checks.SPECIAL.items():
            received = ["start", *events, f"end {raw}"]
            case = self.cases[name]
            self.assertEqual(checks.validate(case, received, markers, code), raw)
            with self.assertRaises(AssertionError):
                checks.validate(case, received, markers, (code + 1) % 6)

    def test_no_confirmation_without_pass(self):
        case = self.cases["terse_mixed_negative"]
        events = ["start", "test_optional skipped", "test_expected xfail", "end 0"]
        self.assertEqual(checks.validate(case, events, ["failure"], 1), 0)
        with self.assertRaises(AssertionError):
            checks.validate(case, events, ["failure"], 0)

    def test_single_execution(self):
        case = self.cases["extra_pass"]
        events = ["start", "test_present passed", "end 0"]
        for receipt, markers in [
            (events * 2, ["positive"]),
            (events, ["positive"] * 2),
            (events[:-1], ["positive"]),
        ]:
            with self.assertRaises(AssertionError):
                checks.validate(case, receipt, markers, 0)

    @unittest.skipUnless(
        os.getenv("PYTEST_EVENT_REPORT"), "set PYTEST_EVENT_REPORT for helper receipts"
    )
    def test_event_receipts(self):
        data = json.loads(Path(os.environ["PYTEST_EVENT_REPORT"]).read_bytes())
        self.assertEqual(data["driver"], sha(Path(checks.__file__)))
        self.assertEqual(data["cases"], sha(Path(checks.reports.__file__)))
        if source := os.getenv("PYTEST_EVENT_HELPER"):
            self.assertEqual(data["helper"], sha(Path(source)))
        for case, row in zip(checks.suite(), data["rows"], strict=True):
            with self.subTest(name=case[0]):
                self.assertEqual(
                    (case[0], list(case[1]), case[-1]),
                    (row["case"], row["flags"], row["group"]),
                )
                self.assertEqual(
                    checks.validate(case, row["events"], row["markers"], row["exit"]),
                    row["pytest_exit"],
                )
